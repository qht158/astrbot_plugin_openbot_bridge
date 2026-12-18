"""v1.8.0 宿主同步群聊直连（RelayDispatcher.ask / POST /v1/host/chat / astrbot_host_chat）测试。"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import relay as relay_mod
from astrbot_plugin_openbot_bridge.bridge.callback import CallbackServer
from astrbot_plugin_openbot_bridge.bridge.relay import (
    NO_REPLY_TOKEN,
    HostChatOutcome,
    RelayDispatcher,
    build_host_chat_prompt,
    is_readonly_host_chat_tool,
)
from bridge_test_helpers import make_plugin

UMO = "aiocqhttp:FriendMessage:10001"


class FakeRequest:
    def __init__(self, body: dict[str, Any], *, token: str = "test-token") -> None:
        self.headers = {"Authorization": f"Bearer {token}"}
        self.query: dict[str, str] = {}
        self._body = body

    async def json(self) -> dict[str, Any]:
        return self._body


class FakeConvMgr:
    def __init__(self, cid: str | None = "cid-1", history: Any = None) -> None:
        self.cid = cid
        self.conversation = type("Conv", (), {"history": history or []})()
        self.updates: list[list[dict[str, Any]]] = []

    async def get_curr_conversation_id(self, umo: str) -> str | None:
        return self.cid

    async def get_conversation(
        self, umo: str, cid: str, create_if_not_exists: bool = False
    ) -> Any:
        return self.conversation

    async def update_conversation(
        self,
        umo: str,
        cid: str,
        history: list[dict[str, Any]] | None = None,
        title: str | None = None,
        persona_id: str | None = None,
        token_usage: int | None = None,
    ) -> None:
        self.updates.append(list(history or []))
        self.conversation.history = list(history or [])


def test_host_chat_helpers() -> None:
    prompt = build_host_chat_prompt(
        "今天中午吃啥？",
        channel_name="闲聊",
        sender_name="AgentA",
        recent_context="用户：大家好",
    )
    assert "闲聊" in prompt
    assert "AgentA说：" in prompt
    assert "今天中午吃啥？" in prompt
    assert "群聊近期对话参考" in prompt
    assert NO_REPLY_TOKEN in prompt

    assert is_readonly_host_chat_tool("astr_kb_search") is True
    assert is_readonly_host_chat_tool("memory_search") is True
    assert is_readonly_host_chat_tool("memory_save") is False
    assert is_readonly_host_chat_tool("send_message_to_user") is False
    assert is_readonly_host_chat_tool("openbot_delegate") is False
    assert is_readonly_host_chat_tool("transfer_to_agentb") is False
    assert is_readonly_host_chat_tool("web_search") is False


@pytest.mark.asyncio
async def test_relay_ask_returns_reply_without_sending_or_persisting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, ctx = make_plugin()
    conv_mgr = FakeConvMgr(
        cid="cid-1", history=[{"role": "user", "content": "早安"}]
    )
    platform = type("Plat", (), {"meta": lambda self: {"name": "qq"}})()
    plugin.context = type(
        "Ctx",
        (),
        {
            "conversation_manager": conv_mgr,
            "get_platform_inst": lambda self, pid: platform,
            "get_config": lambda self, umo="": {},
        },
    )()

    captured: dict[str, Any] = {}

    class FakeTool:
        def __init__(self, name: str) -> None:
            self.name = name

    class FakeToolSet:
        def __init__(self, tools: list[Any] | None = None) -> None:
            self.tools = list(tools or [])

    class FakeConfig:
        def __init__(self, **kw: Any) -> None:
            self.streaming_response = True
            self.call_request_hook = True
            self.add_cron_tools = True
            self.enable_message_delivery = True
            self.max_steps = 8

        @classmethod
        def from_config(cls, raw: dict[str, Any]) -> "FakeConfig":
            return cls()

    class FakeReq:
        def __init__(self) -> None:
            self.conversation = None
            self.contexts: list[Any] = []
            self.prompt = ""
            self.system_prompt = ""
            self.func_tool: Any = None

    class FakeRunner:
        def __init__(self) -> None:
            self.run_context = type("RC", (), {"messages": [{"role": "assistant", "content": "来啦"}]})()
            self.stats = {}

        async def step_until_done(self, max_steps: int):
            captured["max_steps"] = max_steps
            yield "step"

        def get_final_llm_resp(self) -> Any:
            return type("Resp", (), {"completion_text": "我来群里凑个热闹啦~"})()

    class FakeWriter:
        def __init__(self) -> None:
            self.started = False

        async def start_turn(self, meta: Any) -> None:
            self.started = True

        async def finish_turn(self, status: str) -> None:
            pass

    writer = FakeWriter()
    save_calls: list[Any] = []

    async def fake_build_main_agent(**kwargs: Any) -> Any:
        captured["config"] = kwargs["config"]
        req = kwargs["req"]
        req.func_tool = FakeToolSet(
            [
                FakeTool("send_message_to_user"),
                FakeTool("openbot_delegate"),
                FakeTool("astr_kb_search"),
                FakeTool("memory_save"),
            ]
        )
        captured["req"] = req
        return type(
            "BuildRes",
            (),
            {
                "agent_runner": FakeRunner(),
                "provider_request": req,
                "conversation_events": writer,
            },
        )()

    async def fake_save_agent_history(**kwargs: Any) -> bool:
        save_calls.append(kwargs)
        return True

    monkeypatch.setattr(relay_mod, "build_main_agent", fake_build_main_agent)
    monkeypatch.setattr(relay_mod, "MainAgentBuildConfig", FakeConfig)
    monkeypatch.setattr(relay_mod, "save_agent_history", fake_save_agent_history)
    monkeypatch.setattr(
        relay_mod,
        "AgentWakeupEvent",
        lambda **kw: type("Evt", (), kw)(),
    )
    monkeypatch.setattr(
        relay_mod,
        "MessageSession",
        type("MS", (), {"from_str": staticmethod(lambda s: type("S", (), {"platform_id": "aiocqhttp"})())}),
    )
    monkeypatch.setattr(relay_mod, "ProviderRequest", FakeReq)
    monkeypatch.setattr(relay_mod, "ToolSet", FakeToolSet)
    monkeypatch.setattr(relay_mod, "_session_locks", None)

    dispatcher = RelayDispatcher(plugin, plugin._cfg)
    outcome = await dispatcher.ask(
        UMO,
        "欢迎进群！",
        channel_name="协作群",
        sender_name="AgentA",
    )

    assert isinstance(outcome, HostChatOutcome)
    assert outcome.ok is True
    assert outcome.reply == "我来群里凑个热闹啦~"
    assert outcome.persisted is False
    assert outcome.silent is False
    assert ctx.sent == []
    assert save_calls == []
    assert writer.started is False
    assert captured["config"].enable_message_delivery is False
    assert captured["config"].call_request_hook is False
    assert captured["req"].func_tool is None

    # 开启 allow_tools 时只保留只读记忆/知识库搜索工具
    outcome2 = await dispatcher.ask(
        UMO,
        "帮我查下之前聊的计划",
        channel_name="协作群",
        sender_name="用户",
        allow_tools=True,
    )
    assert outcome2.ok is True
    kept_names = [t.name for t in captured["req"].func_tool.tools]
    assert kept_names == ["astr_kb_search"]


@pytest.mark.asyncio
async def test_callback_host_chat_endpoint_validation_and_dispatch() -> None:
    plugin, _ = make_plugin()
    calls: list[dict[str, Any]] = []

    async def fake_ask(umo: str, message: str, **kwargs: Any) -> HostChatOutcome:
        calls.append({"umo": umo, "message": message, **kwargs})
        if message == "busy":
            return HostChatOutcome(ok=False, busy=True, error="正忙")
        if message == "quiet":
            return HostChatOutcome(ok=True, reply="", silent=True)
        return HostChatOutcome(ok=True, reply="收到啦~", characters=4, persisted=False)

    plugin.relay = type("FakeRelay", (), {"ask": staticmethod(fake_ask)})()
    cb = CallbackServer(plugin, plugin.client, plugin.tasks, plugin._cfg)
    cb.token = "test-token"

    # 未授权
    resp_unauth = await cb._handle_host_chat(
        FakeRequest({"umo": UMO, "message": "hi"}, token="wrong")
    )
    assert resp_unauth.status == 401

    # 参数校验
    resp_bad = await cb._handle_host_chat(FakeRequest({"umo": UMO, "message": ""}))
    assert resp_bad.status == 400
    resp_bad_bool = await cb._handle_host_chat(
        FakeRequest({"umo": UMO, "message": "hi", "allow_tools": "yes"})
    )
    assert resp_bad_bool.status == 400

    # 正常调用
    resp_ok = await cb._handle_host_chat(
        FakeRequest(
            {
                "umo": UMO,
                "message": "晚上好",
                "channel_name": "闲聊",
                "sender_name": "用户",
            }
        )
    )
    assert resp_ok.status == 200
    data_ok = json.loads(resp_ok.text)
    assert data_ok["status"] == "ok"
    assert data_ok["reply"] == "收到啦~"
    assert data_ok["persisted"] is False
    assert calls[-1]["channel_name"] == "闲聊"

    # 忙碌 503
    resp_busy = await cb._handle_host_chat(FakeRequest({"umo": UMO, "message": "busy"}))
    assert resp_busy.status == 503

    # 静默返回
    resp_quiet = await cb._handle_host_chat(
        FakeRequest({"umo": UMO, "message": "quiet"})
    )
    assert resp_quiet.status == 200
    assert json.loads(resp_quiet.text)["silent"] is True


@pytest.mark.asyncio
async def test_mcp_astrbot_host_chat(monkeypatch: pytest.MonkeyPatch) -> None:
    mcp_path = Path(__file__).resolve().parent.parent / "mcp" / "astrbot_mcp_server.py"
    spec = importlib.util.spec_from_file_location("astrbot_mcp_server_host_chat_test", mcp_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)

    captured: dict[str, Any] = {}

    async def fake_req(method: str, path: str, **kwargs: Any) -> tuple[int, Any]:
        captured["method"] = method
        captured["path"] = path
        captured["json_body"] = kwargs.get("json_body")
        return 200, {"status": "ok", "reply": "群里好呀~", "silent": False}

    monkeypatch.setattr(mod, "_callback_request", fake_req)
    out = await mod.astrbot_host_chat(
        umo=UMO,
        message="打个招呼",
        channel_name="协作群",
        sender_name="AgentA",
    )
    assert out == "群里好呀~"
    assert captured["method"] == "POST"
    assert captured["path"] == "/v1/host/chat"
    assert captured["json_body"]["channel_name"] == "协作群"
    assert captured["json_body"]["allow_tools"] is False
    assert captured["json_body"]["persist_history"] is False
