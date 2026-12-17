"""Tests for v1.5.1 conversation-context sync (background push -> AstrBot history)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import aiohttp
import pytest

from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager, TaskRecord
from astrbot_plugin_openbot_bridge.bridge.utils import (
    VERSION,
    clamp_sync_context_chars,
    format_context_snippet,
    text_hash,
)
from bridge_test_helpers import find_free_port, make_plugin

UMO = "aiocqhttp:FriendMessage:10001"


class ConversationConflictError(RuntimeError):
    """按类名匹配即可识别，不依赖宿主真实异常类型。"""


class _BaseConvMgr:
    """旧版 AstrBot 的对话管理接口（无 append_message）。"""

    def __init__(self, cid: str | None = "cid-1") -> None:
        self.cid = cid
        self.conversation = type("Conv", (), {"history": []})()
        self.cid_calls: list[str] = []
        self.get_calls: list[tuple[str, str, bool]] = []
        self.update_calls: list[tuple[str, str, list[dict[str, Any]]]] = []

    async def get_curr_conversation_id(self, umo: str) -> str | None:
        self.cid_calls.append(umo)
        return self.cid

    async def get_conversation(
        self,
        umo: str,
        cid: str,
        create_if_not_exists: bool = False,
    ) -> Any:
        self.get_calls.append((umo, cid, create_if_not_exists))
        return self.conversation

    async def update_conversation(
        self,
        umo: str,
        cid: str,
        history: list[dict[str, Any]] | None = None,
    ) -> None:
        self.update_calls.append((umo, cid, list(history or [])))
        self.conversation.history = list(history or [])


class FakeConvMgr(_BaseConvMgr):
    """v4.30+ 接口：append_message(content, cid=..., message_id=...)。"""

    def __init__(
        self,
        cid: str | None = "cid-1",
        *,
        conflicts: int = 0,
        raise_on_append: BaseException | None = None,
    ) -> None:
        super().__init__(cid)
        self.conflicts_left = conflicts
        self.raise_on_append = raise_on_append
        self.attempts: list[dict[str, Any]] = []
        self.appends: list[dict[str, Any]] = []

    async def append_message(
        self,
        content: str,
        *,
        cid: str,
        message_id: str | None = None,
    ) -> str:
        self.attempts.append({"content": content, "cid": cid, "message_id": message_id})
        if self.raise_on_append is not None:
            raise self.raise_on_append
        if self.conflicts_left > 0:
            self.conflicts_left -= 1
            raise ConversationConflictError("conversation changed")
        self.appends.append(
            {"content": content, "cid": cid, "message_id": message_id}
        )
        return str(message_id or "mid")


@pytest.fixture(autouse=True)
def _fast_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """去掉分块/重试的固定等待，保持测试在秒级完成。"""
    orig = asyncio.sleep

    async def _sleep(_delay: float) -> None:
        await orig(0)

    monkeypatch.setattr(asyncio, "sleep", _sleep)


def make_record(**overrides: Any) -> TaskRecord:
    base: dict[str, Any] = {
        "short_id": "a1b2",
        "delivery_id": "del-1",
        "agent_id": "ag-1",
        "agent_name": "AgentA",
        "umo": UMO,
        "sender_id": "10001",
        "task_preview": "帮我看一下本周的出错日志",
    }
    base.update(overrides)
    return TaskRecord(**base)


def plain_texts(sent: list[tuple[str, Any]]) -> list[str]:
    out: list[str] = []
    for _umo, chain in sent:
        if hasattr(chain, "get_plain_text"):
            out.append(chain.get_plain_text())
        else:  # pragma: no cover - 兜底
            out.append(str(chain))
    return out


def attach(ctx: Any, mgr: Any) -> Any:
    ctx.conversation_manager = mgr
    return mgr


# ----------------------------------------------------------------------
# 1) 任务完成：写上下文；纯过程提示不写
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_task_done_syncs_context_and_skips_process_notes() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr())
    rec = make_record()
    calls = {"n": 0}

    async def fake_await(record: TaskRecord, **_kwargs: Any) -> str:
        calls["n"] += 1
        if calls["n"] == 1:
            raise TimeoutError("sync window elapsed")
        return "本周共 3 次出错，已全部修复。"

    plugin.tasks.await_result = fake_await  # type: ignore[method-assign]
    await plugin.tasks.watch_and_push(rec)

    texts = plain_texts(ctx.sent)
    assert any("改为低频继续等待" in t for t in texts)
    assert any("本周共 3 次出错" in t for t in texts)
    assert len(mgr.appends) == 1

    note = mgr.appends[0]["content"]
    assert note.startswith("[OpenBot 后台回传 · 已自动发给用户]")
    assert "智能体「AgentA」" in note
    assert f"任务 #{rec.short_id}" in note
    assert "原任务：帮我看一下本周的出错日志" in note
    assert "本周共 3 次出错" in note
    assert mgr.appends[0]["cid"] == "cid-1"
    assert str(mgr.appends[0]["message_id"]).startswith(
        f"openbot-bridge:task-done:{rec.short_id}:"
    )
    # 过程性提示（低频等待）绝不写入上下文
    assert all("低频" not in a["content"] for a in mgr.attempts)
    await plugin.terminate()


# ----------------------------------------------------------------------
# 2) 失败 / 宽限超时 / 后台异常：写简短失败记录
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_task_failure_and_grace_timeout_sync_short_note() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr())

    async def always_timeout(record: TaskRecord, **_kwargs: Any) -> str:
        raise TimeoutError("still running")

    plugin.tasks.await_result = always_timeout  # type: ignore[method-assign]
    rec1 = make_record(short_id="f001")
    await plugin.tasks.watch_and_push(rec1)
    assert rec1.status == "failed"
    assert len(mgr.appends) == 1
    note1 = mgr.appends[0]["content"]
    assert note1.startswith("[OpenBot 后台回传 · 已自动发给用户]")
    assert "#f001 未完成：后台续等超过" in note1

    async def boom(record: TaskRecord, **_kwargs: Any) -> str:
        raise RuntimeError("网关 502")

    plugin.tasks.await_result = boom  # type: ignore[method-assign]
    rec2 = make_record(short_id="f002")
    await plugin.tasks.watch_and_push(rec2)
    assert len(mgr.appends) == 2
    note2 = mgr.appends[1]["content"]
    assert "#f002 未完成：没跑成功：网关 502" in note2
    # 失败通知本身仍照常发到 IM
    assert any("没跑成功" in t for t in plain_texts(ctx.sent))
    await plugin.terminate()


# ----------------------------------------------------------------------
# 3) 主动推送：push_media 与 /v1/im/send 写正文 + 媒体文件名；可关
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_push_media_and_callback_sync_text_and_media_names(
    tmp_path: Path,
) -> None:
    plugin, ctx = make_plugin(
        {"callback": {"enable_tool_callback": True, "port": find_free_port()}}
    )
    mgr = attach(ctx, FakeConvMgr())
    img = tmp_path / "shot.png"
    doc = tmp_path / "report.pdf"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")
    doc.write_bytes(b"%PDF-1.4 test")

    res = await plugin.tasks.push_media(
        UMO, text="日报见附件", images=[str(img)], files=[str(doc)]
    )
    assert res["sent_chunks"] == 1 and res["sent_media"] == 2
    assert len(mgr.appends) == 1
    note = mgr.appends[0]["content"]
    assert note.startswith("[OpenBot 主动推送 · 已自动发给用户]")
    assert "日报见附件" in note
    assert "图片：shot.png" in note and "文件：report.pdf" in note

    # sync_context=False 时不写上下文
    img2 = tmp_path / "silent.png"
    img2.write_bytes(b"\x89PNG\r\n\x1a\n")
    res2 = await plugin.tasks.push_media(
        UMO, text="只发不记", images=[str(img2)], sync_context=False
    )
    assert res2["sent_media"] == 1
    assert len(mgr.appends) == 1

    # 回调 /v1/im/send：默认同步，显式 false 跳过
    await plugin.callback.ensure()
    headers = {"Authorization": f"Bearer {plugin.callback.token}"}
    url = plugin.callback.url
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{url}/v1/im/send",
                headers=headers,
                json={"umo": UMO, "text": "回调不说话", "sync_context": False},
            ) as resp:
                assert resp.status == 200
            assert len(mgr.appends) == 1

            async with session.post(
                f"{url}/v1/im/send",
                headers=headers,
                json={"umo": UMO, "text": "回调要记一笔"},
            ) as resp:
                assert resp.status == 200
            assert len(mgr.appends) == 2
            assert "回调要记一笔" in mgr.appends[1]["content"]

            async with session.post(
                f"{url}/v1/im/send",
                headers=headers,
                json={"umo": UMO, "text": "坏的开关", "sync_context": "yes"},
            ) as resp:
                assert resp.status == 400
    finally:
        await plugin.terminate()


# ----------------------------------------------------------------------
# 4) 配置关闭：完全不写上下文，但 IM 仍正常发
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sync_disabled_by_config() -> None:
    plugin, ctx = make_plugin({"bridge_general": {"sync_push_to_context": False}})
    mgr = attach(ctx, FakeConvMgr())
    rec = make_record()

    async def done(record: TaskRecord, **_kwargs: Any) -> str:
        return "做完了"

    plugin.tasks.await_result = done  # type: ignore[method-assign]
    await plugin.tasks.watch_and_push(rec)

    assert len(mgr.appends) == 0
    assert mgr.attempts == []
    assert any("做完了" in t for t in plain_texts(ctx.sent))
    assert await plugin._sync_to_context(UMO, "手动调用也不写") is False
    await plugin.terminate()


# ----------------------------------------------------------------------
# 5) 超长截断：按 sync_context_max_chars 截断并注明总字数
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_long_text_is_truncated_with_total_hint() -> None:
    plugin, ctx = make_plugin({"bridge_general": {"sync_context_max_chars": 200}})
    mgr = attach(ctx, FakeConvMgr())
    long_text = "长" * 5000

    assert await plugin._sync_to_context(UMO, long_text) is True
    note = mgr.appends[0]["content"]
    assert note.startswith("长" * 200)
    assert "…（完整内容已发给用户，共 5000 字）" in note
    assert len(note) == 200 + len("…（完整内容已发给用户，共 5000 字）")

    # 辅助函数本身与钳制范围
    assert format_context_snippet("短", 200) == "短"
    assert format_context_snippet("x" * 10, 5) == "xxxxx…（完整内容已发给用户，共 10 字）"
    assert clamp_sync_context_chars(50) == 200
    assert clamp_sync_context_chars(99999) == 8000
    assert clamp_sync_context_chars("bad") == 2000
    assert VERSION == "1.7.1"
    await plugin.terminate()


# ----------------------------------------------------------------------
# 6) 冲突重试：前两次冲突、第三次成功，复用同一个 message_id
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_conflict_retry_reuses_same_message_id() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr(conflicts=2))

    assert await plugin._sync_to_context(UMO, "冲突重试内容") is True
    assert len(mgr.attempts) == 3
    assert len(mgr.appends) == 1
    ids = {a["message_id"] for a in mgr.attempts}
    assert len(ids) == 1
    assert all(str(mid).startswith("openbot-bridge:") for mid in ids)
    await plugin.terminate()


# ----------------------------------------------------------------------
# 7) 同内容短窗口去重
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_duplicate_content_is_deduped_in_short_window() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr())

    assert await plugin._sync_to_context(UMO, "同一条消息") is True
    assert await plugin._sync_to_context(UMO, "同一条消息") is False
    assert len(mgr.appends) == 1

    # 换会话后不算重复
    assert await plugin._sync_to_context("aiocqhttp:FriendMessage:20002", "同一条消息") is True
    assert len(mgr.appends) == 2
    await plugin.terminate()


# ----------------------------------------------------------------------
# 8) 没有当前会话：安全跳过且不新建
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_no_current_conversation_skips_without_creating() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr(cid=None))

    assert await plugin._sync_to_context(UMO, "没有会话") is False
    assert mgr.appends == []
    assert mgr.attempts == []
    assert mgr.get_calls == []  # 不查询/不创建任何对话
    assert mgr.cid_calls == [UMO]
    await plugin.terminate()


# ----------------------------------------------------------------------
# 9) 旧版 AstrBot：get_conversation + update_conversation，且防重
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_legacy_host_falls_back_to_history_update() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr())
    legacy = _BaseConvMgr()
    ctx.conversation_manager = legacy  # 无 append_message

    assert await plugin._sync_to_context(UMO, "旧版写入内容") is True
    assert legacy.get_calls == [(UMO, "cid-1", False)]
    assert len(legacy.conversation.history) == 1
    assert legacy.conversation.history[-1] == {
        "role": "user",
        "content": "旧版写入内容",
    }
    assert "旧版写入内容" in legacy.update_calls[0][2][-1]["content"]

    # 已有相同内容时不再重复追加（绕过插件层去重直接测历史防重）
    note = "重复内容"
    assert await plugin._append_context_legacy(legacy, UMO, "cid-1", note) is True
    before = len(legacy.conversation.history)
    assert await plugin._append_context_legacy(legacy, UMO, "cid-1", note) is True
    assert len(legacy.conversation.history) == before
    await plugin.terminate()


# ----------------------------------------------------------------------
# 10) 上下文接口抛异常：被吞掉记日志，IM 发送照常成功
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_context_exception_is_isolated_from_im_send() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr(raise_on_append=RuntimeError("database offline")))
    rec = make_record(short_id="e001")

    async def done(record: TaskRecord, **_kwargs: Any) -> str:
        return "结果照发不误"

    plugin.tasks.await_result = done  # type: ignore[method-assign]
    await plugin.tasks.watch_and_push(rec)

    assert mgr.appends == []
    assert any("结果照发不误" in t for t in plain_texts(ctx.sent))

    # 主动推送同样不被上下文异常影响
    res = await plugin.tasks.push_media(UMO, text="推送也照发")
    assert res["sent_chunks"] == 1
    assert any("推送也照发" in t for t in plain_texts(ctx.sent))
    assert await plugin._sync_to_context(UMO, "直接调用也返回 False") is False
    await plugin.terminate()


# ----------------------------------------------------------------------
# 11) 终审回归：JSON 字符串 history、跨会话不撞 message_id、低 monotonic 时钟、文本失败仅附件成功
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_legacy_json_string_history_and_cross_session_message_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import time as _time

    plugin, ctx = make_plugin()

    # 11a) 模拟刚开机 time.monotonic() < 60 秒时首次写入不被误判去重
    monkeypatch.setattr(_time, "monotonic", lambda: 12.5)
    mgr = attach(ctx, FakeConvMgr(cid="cid-A"))
    assert await plugin._sync_to_context(UMO, "开机首条消息") is True
    assert len(mgr.appends) == 1

    # 11b) 同一内容推送到两个不同会话，message_id 必须互不碰撞（避免 AstrBot SQLite 全局 event_id 冲突）
    mgr.cid = "cid-B"
    assert await plugin._sync_to_context("aiocqhttp:FriendMessage:20002", "开机首条消息") is True
    assert len(mgr.appends) == 2
    assert mgr.appends[0]["message_id"] != mgr.appends[1]["message_id"]

    # 11c) 真实 AstrBot Conversation.history 为 JSON 字符串时，旧版回退能正确解析并追加
    legacy = _BaseConvMgr(cid="cid-legacy")
    legacy.conversation.history = json.dumps(
        [{"role": "user", "content": "你好"}], ensure_ascii=False
    )
    ctx.conversation_manager = legacy
    assert await plugin._sync_to_context(UMO, "旧版 JSON 字符串历史测试") is True
    assert isinstance(legacy.update_calls[-1][2], list)
    assert len(legacy.update_calls[-1][2]) == 2
    assert legacy.update_calls[-1][2][0] == {"role": "user", "content": "你好"}
    assert legacy.update_calls[-1][2][1] == {
        "role": "user",
        "content": "旧版 JSON 字符串历史测试",
    }

    # 11d) push_media 文本发送全部失败、仅图片成功时，上下文不应谎称正文已发给用户
    mgr2 = attach(ctx, FakeConvMgr(cid="cid-media"))
    img = tmp_path / "only_img.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")

    async def fail_text_only(umo: str, chain: Any) -> None:
        if hasattr(chain, "get_plain_text") and chain.get_plain_text().strip():
            raise RuntimeError("text blocked")
        ctx.sent.append((umo, chain))

    plugin.tasks._send_chain = fail_text_only  # type: ignore[assignment]
    res = await plugin.tasks.push_media(UMO, text="这条正文发不出去", images=[str(img)])
    assert res["sent_chunks"] == 0 and res["sent_media"] == 1
    assert len(mgr2.appends) == 1
    assert "这条正文发不出去" not in mgr2.appends[0]["content"]
    assert "图片：only_img.png" in mgr2.appends[0]["content"]
    await plugin.terminate()


# ----------------------------------------------------------------------
# 12) 与宿主主代理同一把会话锁：宿主主代理正在跑这一轮时不插队，等她写完历史再写
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_context_sync_waits_for_host_session_lock() -> None:
    from astrbot_plugin_openbot_bridge import main as bridge_main

    locks = bridge_main._host_session_locks
    if locks is None:  # pragma: no cover - 老版本宿主
        pytest.skip("host has no session lock")

    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr())

    # 会话空闲：立即写入
    assert await plugin._sync_to_context(UMO, "空闲时直接写") is True
    assert len(mgr.appends) == 1

    # 模拟宿主主代理这一轮正在进行（宿主持有同一把会话锁）
    release = asyncio.Event()
    held = asyncio.Event()

    async def _host_turn() -> None:
        async with locks.acquire_lock(UMO):
            held.set()
            await release.wait()

    host = asyncio.ensure_future(_host_turn())
    await held.wait()

    # 调用方立刻返回（不被阻塞），但此时还不能写入
    assert await asyncio.wait_for(
        plugin._sync_to_context(UMO, "忙碌时延后写"), timeout=2
    ) is True
    for _ in range(5):
        await asyncio.sleep(0)
    assert len(mgr.appends) == 1
    # 延后期间同内容不重复排队
    assert await plugin._sync_to_context(UMO, "忙碌时延后写") is False

    # 宿主主代理这一轮结束后，后台补写
    release.set()
    await host
    for _ in range(50):
        if len(mgr.appends) == 2:
            break
        await asyncio.sleep(0)
    assert len(mgr.appends) == 2
    assert "忙碌时延后写" in mgr.appends[1]["content"]
    await plugin.terminate()


# ----------------------------------------------------------------------
# 13) 全部转发跳过同步 + 非用户新指令边界 + 同 ID 内容冲突不空转重试
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_forward_skips_sync_and_content_conflict_fast_fails() -> None:
    plugin, ctx = make_plugin()
    mgr = attach(ctx, FakeConvMgr())

    # 13a) forward_all 任务不写入 AstrBot 对话历史，但 IM 照常回发
    rec_fwd = make_record(short_id="fwd1", kind="forward")

    async def done(record: TaskRecord, **_kwargs: Any) -> str:
        return "全转发回复"

    plugin.tasks.await_result = done  # type: ignore[method-assign]
    await plugin.tasks.watch_and_push(rec_fwd)
    assert any("全转发回复" in t for t in plain_texts(ctx.sent))
    assert mgr.appends == []

    # 13b) 普通任务回传包含「非用户新指令」边界提示
    rec_ask = make_record(short_id="ask1", kind="ask")
    await plugin.tasks.watch_and_push(rec_ask)
    assert len(mgr.appends) == 1
    assert "非用户新指令" in mgr.appends[0]["content"]

    # 13c) 宿主报 "Event ID already has different content" 时立即放弃，不白等 3 次重试
    conflict_mgr = attach(
        ctx,
        FakeConvMgr(
            raise_on_append=ConversationConflictError(
                "Event ID already has different content"
            )
        ),
    )
    assert await plugin._sync_to_context(UMO, "内容冲突不重试", message_id="mid-dup") is False
    assert len(conflict_mgr.attempts) == 1
    await plugin.terminate()
