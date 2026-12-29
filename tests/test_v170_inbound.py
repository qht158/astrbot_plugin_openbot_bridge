"""v1.7.0 #1 全场景测试：入站上下文（引用 / 媒体 / 近期历史）与零侵入保证。

覆盖阶段三清单：空引用与仅 id 降级、复合引用、发言人回退、多图与 GIF 魔数、
File 异步提取（绝不读 .file）、Record / Video 落盘、嵌套媒体去重、数量截断、
下载超时 / 失效 / HTTP 错误降级、历史 JSON 字符串与 list 与坏 JSON、
history 过滤与脱敏与截断、无会话零副作用、三入口接入。

所有测试只用内存替身，不连真实 AstrBot、不发真实 QQ。
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import inbound as inbound_mod
from astrbot_plugin_openbot_bridge.bridge.inbound import (
    InboundBuilder,
    build_inbound_context,
    redact_sensitive,
)
from bridge_test_helpers import FakeEvent as BridgeFakeEvent
from bridge_test_helpers import make_plugin


# ----------------------------------------------------------------------
# 组件替身：类名必须与宿主一致，inbound 按 type(comp).__name__.lower() 识别
# ----------------------------------------------------------------------
class Plain:
    def __init__(self, text: str) -> None:
        self.text = text


class Image:
    def __init__(self, path: str = "", *, raises: Exception | None = None, delay: float = 0.0) -> None:
        self._path = path
        self._raises = raises
        self._delay = delay

    async def convert_to_file_path(self) -> str:
        if self._delay:
            await asyncio.sleep(self._delay)
        if self._raises is not None:
            raise self._raises
        return self._path


class Record:
    def __init__(self, path: str = "", *, raises: Exception | None = None) -> None:
        self._path = path
        self._raises = raises

    async def convert_to_file_path(self) -> str:
        if self._raises is not None:
            raise self._raises
        return self._path


class Video:
    def __init__(self, path: str = "") -> None:
        self._path = path

    async def convert_to_file_path(self) -> str:
        return self._path


class Face:
    def __init__(self, face_id: str) -> None:
        self.id = face_id


class File:
    """File 组件：同步 .file 属性一旦被读就报错，只允许 get_file()。"""

    def __init__(self, name: str, path: str = "", *, raises: Exception | None = None) -> None:
        self.name = name
        self._path = path
        self._raises = raises
        self.file_reads = 0

    @property
    def file(self) -> str:  # pragma: no cover - 触发即说明实现有 bug
        self.file_reads += 1
        raise AssertionError("异步上下文里读了 File.file 同步属性")

    async def get_file(self) -> str:
        if self._raises is not None:
            raise self._raises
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


class Event:
    def __init__(self, components: list[Any] | None = None, umo: str = "aiocqhttp:FriendMessage:1") -> None:
        self.message_obj = SimpleNamespace(message=list(components or []))
        self.unified_msg_origin = umo


class FakeConvMgr:
    def __init__(self, cid: str | None, history: Any, *, conv: Any = None) -> None:
        self._cid = cid
        self._history = history
        self._conv = conv
        self.calls: list[tuple[str, str, bool]] = []

    async def get_curr_conversation_id(self, umo: str) -> str | None:
        return self._cid

    async def get_conversation(self, umo: str, cid: str, create_if_not_exists: bool = False) -> Any:
        self.calls.append((umo, cid, create_if_not_exists))
        if self._conv is not None:
            return self._conv
        return SimpleNamespace(history=self._history)

    async def new_conversation(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover
        raise AssertionError("入站历史只读，绝不新建会话")

    async def append_message(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover
        raise AssertionError("入站历史只读，绝不写对话")


def make_cfg(**overrides: Any):
    values: dict[tuple[str, str], Any] = {
        ("inbound", "enable_reference"): True,
        ("inbound", "enable_media"): True,
        ("inbound", "enable_history"): True,
        ("inbound", "max_history_messages"): 5,
        ("inbound", "max_history_chars"): 800,
        ("inbound", "max_ref_chars"): 500,
        ("inbound", "media_max_files"): 9,
    }
    values.update({("inbound", key): value for key, value in overrides.items()})

    def cfg(group: str, key: str, default: Any = None) -> Any:
        return values.get((group, key), default)

    return cfg


def builder(**overrides: Any) -> InboundBuilder:
    return InboundBuilder(make_cfg(**overrides))


# ----------------------------------------------------------------------
# 1) 引用消息：空引用 / 仅 id / 复合链 / 发言人回退
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_reply_none_chain_and_empty_text_degrades() -> None:
    ctx = await builder(enable_media=False, enable_history=False).build(
        Event([Reply(chain=None, message_str="", sender_nickname="宿主主代理", sender_id="9")]),
        "看看引用",
    )
    assert "[引用消息]" in ctx.full_text
    assert "发言人「宿主主代理」：（无文字内容）" in ctx.full_text


@pytest.mark.asyncio
async def test_reply_only_id_falls_back_to_sender_id_then_unknown() -> None:
    ctx = await builder(enable_media=False, enable_history=False).build(
        Event([Reply(chain=None, message_str="", sender_nickname="", sender_id="10086")]),
        "问题",
    )
    assert "发言人「10086」" in ctx.full_text

    ctx2 = await builder(enable_media=False, enable_history=False).build(
        Event([Reply(chain=None, message_str="", sender_nickname="", sender_id="")]),
        "问题",
    )
    assert "发言人「未知」" in ctx2.full_text


@pytest.mark.asyncio
async def test_reply_composite_chain_outline_and_media_paths(tmp_path: Path) -> None:
    img = tmp_path / "a.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")
    doc = tmp_path / "b.txt"
    doc.write_text("x", encoding="utf-8")
    rec = tmp_path / "c.amr"
    rec.write_bytes(b"#!AMR")

    chain = [
        Plain("看这个"),
        Image(str(img)),
        Face("178"),
        File("b.txt", str(doc)),
        Record(str(rec)),
    ]
    ctx = await builder(enable_history=False).build(
        Event([Reply(chain=chain, message_str="", sender_nickname="宿主主代理", sender_id="9")]),
        "帮我看图",
    )
    outline = ctx.reference_block
    assert "看这个" in outline
    assert "[图片]" in outline and "[表情:178]" in outline
    assert "[文件:b.txt]" in outline and "[语音]" in outline
    # 引用链里的媒体也要落进附件段落
    assert str(img.resolve()) in ctx.full_text
    assert str(doc.resolve()) in ctx.full_text
    assert str(rec.resolve()) in ctx.full_text
    assert len(ctx.media_paths) == 3


# ----------------------------------------------------------------------
# 2) 媒体：GIF 魔数 / 异步 File / Record / Video / 去重 / 截断
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_gif_detected_by_magic_bytes_without_suffix(tmp_path: Path) -> None:
    magic_gif = tmp_path / "noext"
    magic_gif.write_bytes(b"GIF89a" + b"\x00" * 8)
    old_gif = tmp_path / "old.bin"
    old_gif.write_bytes(b"GIF87a" + b"\x00" * 8)
    suffix_gif = tmp_path / "anim.gif"
    suffix_gif.write_bytes(b"\x00" * 8)
    png = tmp_path / "pic.png"
    png.write_bytes(b"\x89PNG\r\n\x1a\n")

    ctx = await builder(enable_history=False, enable_reference=False).build(
        Event([Image(str(magic_gif)), Image(str(old_gif)), Image(str(suffix_gif)), Image(str(png))]),
        "看图",
    )
    lines = ctx.attachment_block.splitlines()
    assert "- [GIF动图]" in lines[1] and str(magic_gif.resolve()) in lines[1]
    assert "[GIF动图]" in lines[2]
    assert "[GIF动图]" in lines[3]
    assert "[图片]" in lines[4] and "GIF" not in lines[4]


@pytest.mark.asyncio
async def test_file_uses_async_get_file_and_never_reads_file_property(tmp_path: Path) -> None:
    doc = tmp_path / "说明.pdf"
    doc.write_bytes(b"%PDF-1.4")
    seg = File("说明.pdf", str(doc))
    ctx = await builder(enable_history=False, enable_reference=False).build(Event([seg]), "看文件")
    assert seg.file_reads == 0
    assert "- [文件] 说明.pdf ->" in ctx.full_text
    assert str(doc.resolve()) in ctx.full_text


@pytest.mark.asyncio
async def test_file_falls_back_to_path_name_when_name_missing(tmp_path: Path) -> None:
    doc = tmp_path / "auto.docx"
    doc.write_bytes(b"doc")
    ctx = await builder(enable_history=False, enable_reference=False).build(
        Event([File("", str(doc))]), "看文件"
    )
    assert "- [文件] auto.docx ->" in ctx.full_text


@pytest.mark.asyncio
async def test_record_and_video_paths_are_attached(tmp_path: Path) -> None:
    rec = tmp_path / "voice.amr"
    rec.write_bytes(b"#!AMR")
    vid = tmp_path / "clip.mp4"
    vid.write_bytes(b"ftyp")

    ctx = await builder(enable_history=False, enable_reference=False).build(
        Event([Record(str(rec)), Video(str(vid))]), "听一下"
    )
    assert "[语音]" in ctx.full_text and str(rec.resolve()) in ctx.full_text
    assert "[视频]" in ctx.full_text and str(vid.resolve()) in ctx.full_text


@pytest.mark.asyncio
async def test_nested_reply_media_deduplicated(tmp_path: Path) -> None:
    img = tmp_path / "same.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")
    event = Event(
        [
            Reply(chain=[Plain("引用"), Image(str(img))], message_str="引用", sender_nickname="宿主主代理"),
            Image(str(img)),
        ]
    )
    ctx = await builder(enable_history=False).build(event, "问题")
    assert ctx.full_text.count(str(img.resolve())) == 1
    assert len(ctx.media_paths) == 1
    assert len([line for line in ctx.attachment_block.splitlines() if line.startswith("- [")]) == 1


@pytest.mark.asyncio
async def test_media_max_files_truncates(tmp_path: Path) -> None:
    paths = []
    for index in range(4):
        path = tmp_path / f"p{index}.png"
        path.write_bytes(b"\x89PNG\r\n\x1a\n")
        paths.append(str(path))
    ctx = await builder(
        enable_history=False, enable_reference=False, media_max_files=2
    ).build(Event([Image(path) for path in paths]), "看图")
    entries = [line for line in ctx.attachment_block.splitlines() if line.startswith("- [")]
    assert len(entries) == 2
    assert len(ctx.media_paths) == 2


@pytest.mark.asyncio
async def test_media_download_timeout_degrades_without_blocking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(inbound_mod, "MEDIA_TIMEOUT_SECONDS", 0.05)
    ctx = await builder(enable_history=False, enable_reference=False).build(
        Event([Image(str(Path("slow.png")), delay=0.25)]), "看图"
    )
    assert "[图片下载失败/已过期]" in ctx.full_text
    assert ctx.full_text.startswith("[用户问题]\n看图")


@pytest.mark.asyncio
async def test_media_expired_and_http_error_degrade(tmp_path: Path) -> None:
    expired = Image("", raises=FileNotFoundError("文件已过期"))
    http = Image("", raises=RuntimeError("HTTP 404 Not Found"))
    empty = Image("")
    ctx = await builder(enable_history=False, enable_reference=False).build(
        Event([expired, http, empty]), "看图"
    )
    assert ctx.full_text.count("[图片下载失败/已过期]") == 3
    assert ctx.media_paths == []


@pytest.mark.asyncio
async def test_media_path_that_does_not_exist_keeps_note(tmp_path: Path) -> None:
    missing = tmp_path / "gone.png"
    ctx = await builder(enable_history=False, enable_reference=False).build(
        Event([Image(str(missing))]), "看图"
    )
    assert str(missing.resolve()) in ctx.full_text
    assert "（文件不存在或已过期）" in ctx.full_text


# ----------------------------------------------------------------------
# 3) 近期对话历史：解析 / 过滤 / 脱敏 / 截断 / 只读
# ----------------------------------------------------------------------
def history_builder(history: Any) -> InboundBuilder:
    return InboundBuilder(make_cfg(), conv_manager=lambda: FakeConvMgr("cid-1", history))


@pytest.mark.asyncio
async def test_history_accepts_json_string_and_list() -> None:
    items = [{"role": "user", "content": "你好"}, {"role": "assistant", "content": "在的"}]
    from_json = await history_builder(json.dumps(items, ensure_ascii=False)).build(Event([]), "问题")
    from_list = await history_builder(items).build(Event([]), "问题")
    assert "用户：你好" in from_json.history_block
    assert from_json.history_block == from_list.history_block


@pytest.mark.asyncio
async def test_history_broken_json_is_ignored() -> None:
    ctx = await history_builder("{不是合法 JSON").build(Event([]), "问题")
    assert ctx.history_block == ""
    assert ctx.full_text == "问题"


@pytest.mark.asyncio
async def test_history_filters_system_tool_no_save_and_injected_blocks() -> None:
    history = [
        {"role": "system", "content": "人设提示，绝不能泄露"},
        {"role": "tool", "content": "工具返回体"},
        {"role": "user", "content": "用户真说的话"},
        {"role": "assistant", "content": "隐藏回复", "_no_save": True},
        {"role": "assistant", "content": "续写", "_turn_continuation": True},
        {"role": "assistant", "content": "带工具调用", "tool_calls": [{"id": "1"}]},
        {"role": "user", "content": "[OpenBot 后台回传 · 已自动发给用户] 不要回读"},
        {"role": "user", "content": "[OpenBot 主动推送 · 已自动发给用户] 不要回读"},
        {"role": "user", "content": "[OpenBot 静默私聊 · 用户未看到] 不要回读"},
        {"role": "user", "content": "最后一句"},
    ]
    ctx = await history_builder(history).build(Event([]), "问题")
    block = ctx.history_block
    assert "用户真说的话" in block and "最后一句" in block
    for banned in ("人设提示", "工具返回体", "隐藏回复", "续写", "带工具调用", "不要回读"):
        assert banned not in block


@pytest.mark.asyncio
async def test_history_content_parts_skip_think_and_base64_media() -> None:
    history = [
        {
            "role": "assistant",
            "content": [
                {"type": "think", "think": "内心戏不能外传"},
                {"type": "text", "text": "看图结论"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,QUJDRA=="}},
                {"type": "audio_url", "audio_url": {"url": "data:audio/wav;base64,QUJDRA=="}},
            ],
        }
    ]
    ctx = await history_builder(history).build(Event([]), "问题")
    assert "看图结论" in ctx.history_block
    assert "内心戏不能外传" not in ctx.history_block
    assert "base64" not in ctx.history_block
    assert "[图片]" in ctx.history_block and "[语音]" in ctx.history_block


@pytest.mark.asyncio
async def test_history_redacts_assigned_secrets() -> None:
    history = [
        {"role": "user", "content": "token=abcdef123456 帮我记住"},
        {"role": "user", "content": 'api_key: "sk-live-1234567890"'},
        {"role": "user", "content": "password: hunter2"},
        {"role": "user", "content": "secret = topsecret"},
        {"role": "user", "content": "裸的 Bearer eyJhbGciOiJIUzI1NiJ9abc 也要盖住"},
    ]
    ctx = await history_builder(history).build(Event([]), "问题")
    block = ctx.history_block
    for leaked in (
        "abcdef123456",
        "sk-live-1234567890",
        "hunter2",
        "topsecret",
        "eyJhbGciOiJIUzI1NiJ9abc",
    ):
        assert leaked not in block
    assert block.count("***") >= 4
    # 中文内容必须保持完整
    assert "帮我记住" in block


def test_redact_authorization_bearer_header_fully() -> None:
    """整条 Authorization 头脱敏，令牌本体绝不留在明文里。"""
    out = redact_sensitive("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc")
    assert "eyJhbGciOiJIUzI1NiJ9" not in out
    assert "***" in out


def test_redact_sensitive_is_surgical() -> None:
    assert redact_sensitive("请把 token=abc123 换掉") == "请把 token=*** 换掉"
    assert "***" in redact_sensitive("Bearer abcdefgh12345678")
    assert redact_sensitive("普通的 api 文档说明") == "普通的 api 文档说明"
    assert redact_sensitive("") == ""


@pytest.mark.asyncio
async def test_history_message_count_and_char_budget() -> None:
    history = [{"role": "user", "content": f"第{index}句"} for index in range(10)]
    ctx = await history_builder(history).build(
        Event([]), "问题"
    )
    assert len(ctx.history_block.splitlines()) <= 5

    long_text = "字" * 400
    builder_chars = InboundBuilder(
        make_cfg(max_history_messages=5, max_history_chars=300),
        conv_manager=lambda: FakeConvMgr("cid-1", [{"role": "user", "content": long_text}]),
    )
    ctx2 = await builder_chars.build(Event([]), "问题")
    line = ctx2.history_block
    assert "…（共 400 字）" in line
    assert len(line) < 200


@pytest.mark.asyncio
async def test_history_skips_safely_without_conversation_and_never_writes() -> None:
    mgr = FakeConvMgr(None, "[]")
    builder_none = InboundBuilder(make_cfg(), conv_manager=lambda: mgr)
    ctx = await builder_none.build(Event([]), "问题")
    assert ctx.history_block == "" and ctx.full_text == "问题"
    assert mgr.calls == []

    mgr2 = FakeConvMgr("cid-9", [{"role": "user", "content": "旧话"}])
    ctx2 = await InboundBuilder(make_cfg(), conv_manager=lambda: mgr2).build(Event([]), "问题")
    assert "旧话" in ctx2.history_block
    # 只读快照：create_if_not_exists 必须为 False
    assert mgr2.calls == [("aiocqhttp:FriendMessage:1", "cid-9", False)]


@pytest.mark.asyncio
async def test_history_missing_conversation_manager_is_safe() -> None:
    ctx = await InboundBuilder(make_cfg(), conv_manager=lambda: None).build(Event([]), "问题")
    assert ctx.history_block == ""
    # conv_manager 回调本身抛异常也不能阻断
    def boom() -> Any:
        raise RuntimeError("宿主还没就绪")

    ctx2 = await InboundBuilder(make_cfg(), conv_manager=boom).build(Event([]), "问题")
    assert ctx2.full_text == "问题"


# ----------------------------------------------------------------------
# 4) 零侵入与容错
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_zero_intrusion_when_all_switches_off() -> None:
    seg = Image(str(Path("x.png")))
    ctx = await builder(
        enable_reference=False, enable_media=False, enable_history=False
    ).build(Event([Reply(chain=None, message_str="引用"), seg]), "原文")
    assert ctx.full_text == "原文"
    assert ctx.media_paths == []


@pytest.mark.asyncio
async def test_zero_intrusion_when_nothing_extracted() -> None:
    ctx = await builder().build(Event([Plain("普通一句话")]), "原文")
    assert ctx.full_text == "原文"
    assert ctx.reference_block == "" and ctx.attachment_block == "" and ctx.history_block == ""


@pytest.mark.asyncio
async def test_no_event_returns_text_unchanged() -> None:
    ctx = await builder().build(None, "原文")
    assert ctx.full_text == "原文"


@pytest.mark.asyncio
async def test_component_iteration_failure_returns_text() -> None:
    class BrokenEvent:
        unified_msg_origin = "umo"

        def get_messages(self) -> Any:
            raise RuntimeError("组件坏了")

        @property
        def message_obj(self) -> Any:
            raise RuntimeError("连 message_obj 都坏了")

    ctx = await builder().build(BrokenEvent(), "原文")
    assert ctx.full_text == "原文"


@pytest.mark.asyncio
async def test_build_inbound_context_helper_matches_builder() -> None:
    ctx = await build_inbound_context(
        Event([Reply(chain=None, message_str="引用内容", sender_nickname="宿主主代理")]),
        "问题",
        cfg=make_cfg(enable_media=False, enable_history=False),
    )
    assert "[引用消息]" in ctx.full_text and "引用内容" in ctx.full_text


# ----------------------------------------------------------------------
# 5) 三个派单入口都接入入站上下文
# ----------------------------------------------------------------------
class StubClient:
    def __init__(self) -> None:
        self.agents = [{"id": "ag-1", "name": "AgentA"}, {"id": "ag-2", "name": "AgentB"}]
        self.sent: list[tuple[str, str]] = []
        self._counter = 0

    def connection_info(self) -> dict[str, Any]:
        return {"base_url": "http://127.0.0.1:4321", "token_loaded": True, "automation_dir": "/tmp"}

    async def list_agents(self, force_refresh: bool = False) -> list[dict[str, Any]]:
        return list(self.agents)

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


def _reply_event() -> BridgeFakeEvent:
    return BridgeFakeEvent(
        umo="aiocqhttp:FriendMessage:888",
        sender_id="888",
        admin=True,
        text="这图什么意思",
        components=[Reply(chain=None, message_str="被引用的原话", sender_nickname="宿主主代理")],
    )


@pytest.mark.asyncio
async def test_sync_delegate_attaches_inbound_context() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA"}})
    stub = StubClient()
    plugin.client = stub
    plugin.tasks.client = stub
    event = _reply_event()

    await plugin.tool_openbot_delegate(event, "这图什么意思", agent="AgentA")
    payload = stub.sent[0][1]
    assert payload.startswith("[用户问题]\n这图什么意思")
    assert "[引用消息]" in payload and "被引用的原话" in payload
    await plugin.terminate()


@pytest.mark.asyncio
async def test_async_delegate_attaches_inbound_context() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA"}})
    stub = StubClient()
    plugin.client = stub
    plugin.tasks.client = stub
    event = _reply_event()

    await plugin.tool_openbot_delegate_async(event, "这图什么意思", agent="AgentA")
    payload = stub.sent[0][1]
    assert "[引用消息]" in payload and "被引用的原话" in payload
    await plugin.terminate()


@pytest.mark.asyncio
async def test_ask_command_attaches_inbound_context() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA"}})
    stub = StubClient()
    plugin.client = stub
    plugin.tasks.client = stub
    event = _reply_event()

    await plugin.cmd_ask(event, "@AgentA 这图什么意思")
    payload = stub.sent[0][1]
    assert "[引用消息]" in payload
    assert "被引用的原话" in payload
    await plugin.terminate()


@pytest.mark.asyncio
async def test_ask_command_without_inbound_content_stays_plain() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA"}})
    stub = StubClient()
    plugin.client = stub
    plugin.tasks.client = stub
    event = BridgeFakeEvent(
        umo="aiocqhttp:FriendMessage:889",
        sender_id="889",
        admin=True,
        text="@AgentA 你好",
        components=[],
    )

    await plugin.cmd_ask(event, "@AgentA 你好")
    payload = stub.sent[0][1]
    assert payload == "你好"
    await plugin.terminate()
