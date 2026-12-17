"""v1.6.0 回传方式 relay / direct / silent 的回归测试。

覆盖：投递方式规整、旧任务记录兼容、silent 不发不降级、relay 成功/失败/兜底、
relay 免打扰与纯函数、宿主缺依赖时降级、会话忙时 defer、`/v1/im/send` 参数校验。
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import relay as relay_mod
from astrbot_plugin_openbot_bridge.bridge.callback import CallbackServer
from astrbot_plugin_openbot_bridge.bridge.relay import (
    NO_REPLY_TOKEN,
    RelayDispatcher,
    RelayOutcome,
    build_relay_prompt,
    is_blocked_relay_tool,
    is_no_reply,
    parse_history,
    truncate_relay_text,
)
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskRecord
from astrbot_plugin_openbot_bridge.bridge.utils import (
    VALID_DELIVERY_MODES,
    VERSION,
    clamp_relay_max_chars,
    clamp_relay_timeout,
    normalize_delivery_mode,
)
from bridge_test_helpers import find_free_port, make_plugin

UMO = "aiocqhttp:FriendMessage:10001"


# ----------------------------------------------------------------------
# 测试替身
# ----------------------------------------------------------------------
class FakeConvMgr:
    """够用的对话管理器：有 cid、能 append、能读一条历史。"""

    def __init__(self, cid: str | None = "cid-1", history: Any = None) -> None:
        self.cid = cid
        self.conversation = type("Conv", (), {"history": history or []})()
        self.appends: list[dict[str, Any]] = []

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
        self.conversation.history = list(history or [])

    async def append_message(
        self, content: str, *, cid: str, message_id: str | None = None
    ) -> str:
        self.appends.append({"content": content, "cid": cid, "message_id": message_id})
        return str(message_id or "mid")


def make_record(**overrides: Any) -> TaskRecord:
    base: dict[str, Any] = {
        "short_id": "r001",
        "delivery_id": "del-1",
        "agent_id": "ag-1",
        "agent_name": "AgentA",
        "umo": UMO,
        "sender_id": "10001",
        "task_preview": "整理本周测试报告",
    }
    base.update(overrides)
    return TaskRecord(**base)


def plain_texts(sent: list[tuple[str, Any]]) -> list[str]:
    out: list[str] = []
    for _umo, chain in sent:
        out.append(chain.get_plain_text() if hasattr(chain, "get_plain_text") else str(chain))
    return out


class FakeRequest:
    def __init__(self, body: dict[str, Any], *, token: str = "test-token") -> None:
        self.headers = {"Authorization": f"Bearer {token}"}
        self.query: dict[str, str] = {}
        self._body = body

    async def json(self) -> dict[str, Any]:
        return self._body


# ----------------------------------------------------------------------
# 1) 工具函数与旧记录兼容
# ----------------------------------------------------------------------
def test_delivery_mode_helpers() -> None:
    assert VALID_DELIVERY_MODES == ("relay", "direct", "silent")
    assert normalize_delivery_mode("RELAY") == "relay"
    assert normalize_delivery_mode(" Silent ") == "silent"
    assert normalize_delivery_mode("bogus") == "direct"
    assert normalize_delivery_mode("bogus", "silent") == "silent"
    assert normalize_delivery_mode(None, "") == "direct"
    assert normalize_delivery_mode(42, "relay") == "relay"

    assert clamp_relay_max_chars(0) == 200
    assert clamp_relay_max_chars(999999) == 16000
    assert clamp_relay_max_chars("3000") == 3000
    assert clamp_relay_timeout(0) == 15.0
    assert clamp_relay_timeout(99999) == 600.0
    assert clamp_relay_timeout("45") == 45.0


def test_legacy_task_record_defaults_to_direct() -> None:
    record = TaskRecord.from_dict(
        {
            "short_id": "old1",
            "delivery_id": "del-old",
            "agent_id": "ag-1",
            "agent_name": "AgentA",
            "umo": UMO,
            "task_preview": "旧任务",
            "status": "completed",
        }
    )
    assert record.delivery_mode == "direct"


def test_legacy_tasks_json_is_loaded_as_direct(isolate_bridge_dirs: dict[str, Path]) -> None:
    path = isolate_bridge_dirs["data"] / "tasks.json"
    path.write_text(
        json.dumps(
            {
                "records": [
                    {
                        "short_id": "old2",
                        "delivery_id": "del-old2",
                        "agent_id": "ag-1",
                        "agent_name": "AgentA",
                        "umo": UMO,
                        "task_preview": "v1.5.1 时代留下的任务",
                        "status": "failed",
                    }
                ]
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    plugin, _ctx = make_plugin()
    record = plugin.tasks._records["old2"]
    assert record.delivery_mode == "direct"
    assert plugin.tasks.record_mode(record) == "direct"


# ----------------------------------------------------------------------
# 2) relay 纯函数（不碰宿主）
# ----------------------------------------------------------------------
def test_relay_prompt_and_no_reply_detection() -> None:
    prompt = build_relay_prompt(
        "跑完了，35 条测试全过。",
        hint="只说结论",
        sender_name="AgentF",
        attachments=[r"C:\tmp\a.png"],
        max_chars=4000,
    )
    assert "用户本人还没看到" in prompt
    assert "「AgentF」" in prompt
    assert NO_REPLY_TOKEN in prompt
    assert "补充提示：只说结论" in prompt
    assert r"C:\tmp\a.png" in prompt
    assert prompt.rstrip().endswith("跑完了，35 条测试全过。")

    long_text = "字" * 50
    cut = truncate_relay_text(long_text, 10)
    assert cut.startswith("字" * 10)
    assert "共 50 字" in cut

    assert is_no_reply("[NO_REPLY]")
    assert is_no_reply(" [no_reply]\n（用户在开会）")
    assert is_no_reply("")
    assert not is_no_reply("测试全过了，可以发布。")

    assert is_blocked_relay_tool("openbot_delegate")
    assert is_blocked_relay_tool("transfer_to_agent")
    assert is_blocked_relay_tool("helper_report")
    assert not is_blocked_relay_tool("send_message_to_user")

    assert parse_history(type("C", (), {"history": '[{"role":"user","content":"hi"}]'})()) == [
        {"role": "user", "content": "hi"}
    ]
    assert parse_history(type("C", (), {"history": "not json"})()) == []
    assert parse_history(type("C", (), {"history": None})()) == []


def test_strip_recursion_tools_removes_bridge_tools() -> None:
    class Tool:
        def __init__(self, name: str) -> None:
            self.name = name

    tools = [Tool("openbot_delegate"), Tool("web_search"), Tool("transfer_to_agentb")]
    tool_set = type("TS", (), {"tools": tools})()
    request = type("Req", (), {"func_tool": tool_set})()
    RelayDispatcher._strip_recursion_tools(request)
    assert [tool.name for tool in tool_set.tools] == ["web_search"]


# ----------------------------------------------------------------------
# 3) silent：绝不发、绝不降级
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_silent_completion_writes_context_only() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    rec = make_record(delivery_mode="silent")

    async def fake_await(record: TaskRecord, **_kwargs: Any) -> str:
        return "已清理 12 个临时文件。"

    plugin.tasks.await_result = fake_await  # type: ignore[method-assign]
    await plugin.tasks.watch_and_push(rec)

    assert ctx.sent == []
    assert len(mgr.appends) == 1
    note = mgr.appends[0]["content"]
    assert note.startswith("[OpenBot 静默私聊 · 用户未看到")
    assert "已清理 12 个临时文件。" in note
    await plugin.terminate()


@pytest.mark.asyncio
async def test_silent_push_media_never_sends_or_falls_back(tmp_path: Path) -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    img = tmp_path / "chart.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")

    res = await plugin.tasks.push_media(
        UMO, text="只是留档", images=[str(img)], delivery_mode="silent"
    )
    assert res["delivery_mode"] == "silent"
    assert res["sent_chunks"] == 0 and res["sent_media"] == 0
    assert res["relayed"] is False and res["fallback_used"] is False
    assert ctx.sent == []
    assert len(mgr.appends) == 1
    note = mgr.appends[0]["content"]
    assert note.startswith("[OpenBot 静默私聊 · 用户未看到")
    assert "只是留档" in note and "chart.png" in note
    await plugin.terminate()


# ----------------------------------------------------------------------
# 4) relay：由主代理转述 / 失败留痕 / 兜底直发
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_relay_completion_skips_direct_send() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    rec = make_record(delivery_mode="relay")
    seen: dict[str, Any] = {}

    async def fake_handler(**kwargs: Any) -> RelayOutcome:
        seen.update(kwargs)
        return RelayOutcome(ok=True, sent=True, characters=12)

    plugin.tasks._relay_handler = fake_handler
    plugin.tasks.await_result = lambda *a, **k: asyncio.sleep(0, result="报告原文")  # type: ignore[assignment]
    await plugin.tasks.watch_and_push(rec)

    assert seen["umo"] == UMO
    assert seen["text"] == "报告原文"
    assert seen["sender_name"] == "AgentA"
    assert callable(seen["deliver_direct"])
    # 主代理自己说话了，插件不再发一条拼装消息，也不重复写上下文
    assert ctx.sent == []
    assert mgr.appends == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_failure_without_fallback_leaves_note() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    rec = make_record(delivery_mode="relay", short_id="r002")

    async def fake_handler(**kwargs: Any) -> RelayOutcome:
        return RelayOutcome(ok=False, error="会话被占用超过 120 秒")

    plugin.tasks._relay_handler = fake_handler
    plugin.tasks.await_result = lambda *a, **k: asyncio.sleep(0, result="报告原文")  # type: ignore[assignment]
    await plugin.tasks.watch_and_push(rec)

    assert ctx.sent == []
    assert len(mgr.appends) == 1
    note = mgr.appends[0]["content"]
    assert note.startswith("[OpenBot 私信回传 · 未发出 · 用户未看到]")
    assert "会话被占用超过 120 秒" in note
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_fallback_delivers_direct_and_syncs_context() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    rec = make_record(delivery_mode="relay", short_id="r003")

    async def fake_handler(**kwargs: Any) -> RelayOutcome:
        delivered = await kwargs["deliver_direct"](kwargs["text"])
        return RelayOutcome(ok=True, fallback=True, sent=delivered)

    plugin.tasks._relay_handler = fake_handler
    plugin.tasks.await_result = lambda *a, **k: asyncio.sleep(0, result="兜底内容")  # type: ignore[assignment]
    await plugin.tasks.watch_and_push(rec)

    texts = plain_texts(ctx.sent)
    assert any("兜底内容" in text for text in texts)
    assert len(mgr.appends) == 1
    assert mgr.appends[0]["content"].startswith("[OpenBot 后台回传 · 已自动发给用户]")
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_and_silent_skip_process_notices() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr

    async def always_timeout(record: TaskRecord, **_kwargs: Any) -> str:
        raise TimeoutError("still running")

    plugin.tasks.await_result = always_timeout  # type: ignore[method-assign]

    await plugin.tasks.watch_and_push(make_record(delivery_mode="relay", short_id="r004"))
    await plugin.tasks.watch_and_push(make_record(delivery_mode="silent", short_id="r005"))

    texts = plain_texts(ctx.sent)
    assert all("低频继续等待" not in text for text in texts)
    assert all("已停止自动轮询" not in text for text in texts)
    assert len(mgr.appends) == 2
    assert mgr.appends[0]["content"].startswith("[OpenBot 私信回传 · 未发出")
    assert mgr.appends[1]["content"].startswith("[OpenBot 静默私聊 · 用户未看到")
    await plugin.terminate()


# ----------------------------------------------------------------------
# 5) RelayDispatcher：降级、defer、关闭兜底
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_relay_unavailable_falls_back_to_direct(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = make_plugin()
    monkeypatch.setattr(relay_mod, "build_main_agent", None)
    assert plugin.relay.available() is False

    calls: list[str] = []

    async def deliver(text: str) -> bool:
        calls.append(text)
        return True

    outcome = await plugin.relay.relay(UMO, "报告", deliver_direct=deliver)
    assert calls == ["报告"]
    assert outcome.ok is True and outcome.fallback is True and outcome.sent is True
    assert "宿主缺少 relay 依赖" in outcome.error
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_without_deliverable_or_fallback_returns_error() -> None:
    plugin, _ctx = make_plugin({"subagent": {"relay_fallback_to_direct": False}})
    outcome = await plugin.relay.relay(UMO, "报告")
    assert outcome.ok is False
    assert outcome.fallback is False
    assert "relay" in outcome.as_dict()["mode"]

    # 空内容直接拒绝，不回头调直发
    calls: list[str] = []

    async def deliver(text: str) -> bool:
        calls.append(text)
        return True

    empty = await plugin.relay.relay(UMO, "   ", deliver_direct=deliver)
    assert empty.ok is False and calls == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_defers_when_session_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    plugin, _ctx = make_plugin()
    jobs: list[Any] = []

    def fake_spawn(coro: Any, label: str = "") -> Any:
        jobs.append((coro, label))
        return None

    async def busy(_umo: str) -> bool:
        return True

    monkeypatch.setattr(plugin.tasks, "spawn", fake_spawn)
    monkeypatch.setattr(plugin.relay, "_is_busy", busy)

    calls: list[str] = []

    async def deliver(text: str) -> bool:
        calls.append(text)
        return True

    outcome = await plugin.relay.relay(
        UMO, "报告", defer_if_busy=True, deliver_direct=deliver
    )
    assert outcome.ok is True and outcome.deferred is True
    assert calls == []
    assert len(jobs) == 1 and jobs[0][1] == "relay-deferred"
    # 后台任务的协程没有被 await，测试结束前主动关闭避免告警
    jobs[0][0].close()
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_turn_requires_existing_conversation() -> None:
    plugin, ctx = make_plugin()
    ctx.conversation_manager = FakeConvMgr(cid=None)
    calls: list[str] = []

    async def deliver(text: str) -> bool:
        calls.append(text)
        return True

    outcome = await plugin.relay.relay(UMO, "报告", deliver_direct=deliver)
    assert outcome.fallback is True and outcome.ok is True
    assert calls == ["报告"]
    assert "不新建" in outcome.error
    # 没有当前对话时一次会话写入都不该发生
    assert ctx.conversation_manager.appends == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_reentry_is_skipped() -> None:
    plugin, _ctx = make_plugin()
    plugin.relay._active.add(UMO)
    calls: list[str] = []

    async def deliver(text: str) -> bool:
        calls.append(text)
        return True

    outcome = await plugin.relay.relay(UMO, "报告", deliver_direct=deliver)
    assert outcome.ok is False
    assert "正在私信转述" in outcome.error
    assert calls == []
    plugin.relay._active.discard(UMO)
    await plugin.terminate()


# ----------------------------------------------------------------------
# 6) /v1/im/send 参数校验与三种模式的返回
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_im_send_rejects_invalid_delivery_mode() -> None:
    plugin, ctx = make_plugin()
    ctx.conversation_manager = FakeConvMgr()
    plugin.callback.token = "test-token"

    for bad in (123, "loud", ""):
        resp = await plugin.callback._handle_im_send(
            FakeRequest({"umo": UMO, "text": "hi", "delivery_mode": bad})
        )
        assert resp.status == 400, bad
        payload = json.loads(resp.body.decode("utf-8"))
        assert "delivery_mode" in payload["error"]

    resp = await plugin.callback._handle_im_send(
        FakeRequest({"umo": UMO, "text": "hi", "sender_name": 5})
    )
    assert resp.status == 400
    await plugin.terminate()


@pytest.mark.asyncio
async def test_im_send_defaults_to_direct_and_reports_mode() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    plugin.callback.token = "test-token"

    resp = await plugin.callback._handle_im_send(
        FakeRequest({"umo": UMO, "text": "默认照旧"})
    )
    assert resp.status == 200
    payload = json.loads(resp.body.decode("utf-8"))
    assert payload["delivery_mode"] == "direct"
    assert payload["sent_chunks"] == 1
    assert payload["relayed"] is False
    assert any("默认照旧" in text for text in plain_texts(ctx.sent))
    await plugin.terminate()


@pytest.mark.asyncio
async def test_im_send_silent_and_relay_paths() -> None:
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr
    plugin.callback.token = "test-token"

    resp = await plugin.callback._handle_im_send(
        FakeRequest({"umo": UMO, "text": "留档", "delivery_mode": "silent"})
    )
    payload = json.loads(resp.body.decode("utf-8"))
    assert resp.status == 200
    assert payload["delivery_mode"] == "silent" and payload["silent"] is True
    assert payload["sent_chunks"] == 0
    assert ctx.sent == []

    # relay 被 stub：验证回调把 delivery_mode / sender_name / relay_hint 透传过去
    captured: dict[str, Any] = {}

    async def fake_handler(**kwargs: Any) -> RelayOutcome:
        captured.update(kwargs)
        return RelayOutcome(ok=True, sent=True, characters=3)

    plugin.tasks._relay_handler = fake_handler
    resp = await plugin.callback._handle_im_send(
        FakeRequest(
            {
                "umo": UMO,
                "text": "转述一下",
                "delivery_mode": "relay",
                "sender_name": "AgentF",
                "relay_hint": "只说结论",
            }
        )
    )
    payload = json.loads(resp.body.decode("utf-8"))
    assert resp.status == 200
    assert payload["relayed"] is True and payload["delivery_mode"] == "relay"
    assert captured["sender_name"] == "AgentF"
    assert captured["hint"] == "只说结论"
    assert captured["defer_if_busy"] is True
    await plugin.terminate()


def test_callback_version_and_default_mode_wiring() -> None:
    plugin, _ctx = make_plugin()
    server = CallbackServer(plugin, plugin.client, plugin.tasks, plugin._cfg)
    assert server.version == VERSION
    assert isinstance(plugin.relay, RelayDispatcher)
    assert plugin.tasks._relay_handler is not None
    default = plugin._delivery_mode_arg("")
    assert default[1] == ""
    assert default[0] in VALID_DELIVERY_MODES
    bad = plugin._delivery_mode_arg("shout")
    assert bad[0] == "" and "delivery_mode" in bad[1]


# ----------------------------------------------------------------------
# 7) 终审补强回归：禁兜底防泄漏、sender_name 保留、发图后不吞文字
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_im_send_relay_no_fallback_never_leaks_and_returns_502_error() -> None:
    plugin, ctx = make_plugin({"subagent": {"relay_fallback_to_direct": False}})
    ctx.conversation_manager = FakeConvMgr(cid=None)
    plugin.callback.token = "test-token"

    resp = await plugin.callback._handle_im_send(
        FakeRequest(
            {
                "umo": UMO,
                "text": "私下给主代理的内部汇报",
                "delivery_mode": "relay",
                "sender_name": "AgentA",
            }
        )
    )
    payload = json.loads(resp.body.decode("utf-8"))
    assert resp.status == 502
    assert payload["status"] == "error"
    assert payload["fallback_used"] is False
    assert payload["relayed"] is False
    assert payload["sent_chunks"] == 0
    assert payload.get("error")
    # 绝不能越权直发到 QQ
    assert ctx.sent == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_im_send_relay_fallback_reports_fallback_used_not_relayed() -> None:
    plugin, ctx = make_plugin({"subagent": {"relay_fallback_to_direct": True}})
    ctx.conversation_manager = FakeConvMgr(cid=None)
    plugin.callback.token = "test-token"

    resp = await plugin.callback._handle_im_send(
        FakeRequest(
            {
                "umo": UMO,
                "text": "允许兜底的通知",
                "delivery_mode": "relay",
            }
        )
    )
    payload = json.loads(resp.body.decode("utf-8"))
    assert resp.status == 200
    assert payload["fallback_used"] is True
    assert payload["relayed"] is False
    assert payload["sent_chunks"] == 1
    assert any("允许兜底的通知" in t for t in plain_texts(ctx.sent))
    await plugin.terminate()


@pytest.mark.asyncio
async def test_silent_push_includes_sender_name_and_bypasses_direct_sync_toggle() -> None:
    plugin, ctx = make_plugin({"bridge_general": {"sync_push_to_context": False}})
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr

    res = await plugin.tasks.push_media(
        UMO,
        text="后台核验已记录",
        delivery_mode="silent",
        sender_name="AgentA",
    )
    assert res["silent"] is True
    assert res["synced"] is True
    assert ctx.sent == []
    assert len(mgr.appends) == 1
    assert "来自「AgentA」" in mgr.appends[0]["content"]
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_turn_preserves_text_after_media_only_send_message_to_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """主代理先用 send_message_to_user 发图（无文字），再输出文字正文时，文字不能被吞掉。"""
    plugin, ctx = make_plugin()
    mgr = FakeConvMgr()
    ctx.conversation_manager = mgr

    class FakePlatform:
        def meta(self) -> Any:
            return type(
                "Meta",
                (),
                {"id": "aiocqhttp", "name": "aiocqhttp", "support_proactive_message": True},
            )()

    ctx.get_platform_inst = lambda _pid: FakePlatform()

    saved_calls: list[dict[str, Any]] = []
    writer_events: list[str] = []

    class FakeWriter:
        async def start_turn(self, meta: Any) -> None:
            writer_events.append("start")

        async def finish_turn(self, status: str) -> None:
            writer_events.append(f"finish:{status}")

    class FakeRunner:
        def __init__(self, event_obj: Any) -> None:
            self._event = event_obj
            self.run_context = type("RC", (), {"messages": []})()
            self.stats = None

        async def step_until_done(self, max_steps: int):
            # 模拟 send_message_to_user 只发了图片（设 _has_send_oper=True，但 plain_texts 为空）
            self._event._has_send_oper = True
            if False:
                yield None

        def get_final_llm_resp(self) -> Any:
            return type("Resp", (), {"completion_text": "图发过去啦，指标涨了 12%！", "role": "assistant"})()

    async def fake_build_main_agent(**kwargs: Any) -> Any:
        ev = kwargs["event"]
        return type(
            "BuildRes",
            (),
            {
                "agent_runner": FakeRunner(ev),
                "provider_request": kwargs["req"],
                "conversation_events": FakeWriter(),
            },
        )()

    async def fake_save_history(**kwargs: Any) -> bool:
        saved_calls.append(kwargs)
        return True

    monkeypatch.setattr(relay_mod, "build_main_agent", fake_build_main_agent)
    monkeypatch.setattr(relay_mod, "save_agent_history", fake_save_history)
    monkeypatch.setattr(relay_mod, "_session_locks", None)

    outcome = await plugin.relay.relay(UMO, "图表好了", sender_name="AgentA")
    assert outcome.ok is True
    assert outcome.sent is True
    assert outcome.silent is False
    assert len(saved_calls) == 1
    assert writer_events == ["start", "finish:completed"]
    # 文字正文必须发出去，不能因为 _has_send_oper=True 而被吞掉
    assert any("指标涨了 12%" in t for t in plain_texts(ctx.sent))
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_turn_media_only_empty_reply_still_saves_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """主代理通过 send_message_to_user 发完消息且最终文本为空时，不能误判为 [NO_REPLY]。"""
    plugin, ctx = make_plugin()
    ctx.conversation_manager = FakeConvMgr()
    ctx.get_platform_inst = lambda _pid: type(
        "P", (), {"meta": lambda self: type("M", (), {"id": "aiocqhttp", "name": "aiocqhttp", "support_proactive_message": True})()}
    )()

    saved_calls: list[dict[str, Any]] = []
    writer_events: list[str] = []

    class FakeWriter:
        async def start_turn(self, meta: Any) -> None:
            writer_events.append("start")

        async def finish_turn(self, status: str) -> None:
            writer_events.append(f"finish:{status}")

    class FakeRunner:
        def __init__(self, event_obj: Any) -> None:
            self._event = event_obj
            self.run_context = type("RC", (), {"messages": []})()
            self.stats = None

        async def step_until_done(self, max_steps: int):
            self._event._has_send_oper = True
            self._event.set_extra("_send_message_to_user_current_session_plain_texts", ["已直接用工具发出"])
            if False:
                yield None

        def get_final_llm_resp(self) -> Any:
            return type("Resp", (), {"completion_text": "", "role": "assistant"})()

    async def fake_build_main_agent(**kwargs: Any) -> Any:
        return type(
            "BuildRes",
            (),
            {
                "agent_runner": FakeRunner(kwargs["event"]),
                "provider_request": kwargs["req"],
                "conversation_events": FakeWriter(),
            },
        )()

    async def fake_save_history(**kwargs: Any) -> bool:
        saved_calls.append(kwargs)
        return True

    monkeypatch.setattr(relay_mod, "build_main_agent", fake_build_main_agent)
    monkeypatch.setattr(relay_mod, "save_agent_history", fake_save_history)
    monkeypatch.setattr(relay_mod, "_session_locks", None)

    outcome = await plugin.relay.relay(UMO, "汇报内容")
    assert outcome.ok is True
    assert outcome.sent is True
    assert outcome.silent is False
    assert len(saved_calls) == 1
    assert writer_events == ["start", "finish:completed"]
    assert ctx.sent == []
    await plugin.terminate()
