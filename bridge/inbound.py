"""入站上下文与媒体自动附带（v1.7.0 #1）。

派单给 OpenBot 之前，从当前 AstrMessageEvent 里额外捞三样东西附在任务文本后面：

    [用户问题]      用户这次真正要子代理做的事
    [引用消息]      被引用消息的文字与发言人
    [附件文件]      图片 / GIF 动图 / 文件 / 语音 / 视频的本机绝对路径
    [近期对话摘要]  最近 N 条对话（只读、脱敏、截断）

零侵入保证：三个开关全关，或本次既无引用也无媒体也无历史时，
build() 直接原样返回传入的文本，不包任何外壳，与 v1.6.0 完全一致。

全程异步：媒体下载与历史读取都 await，下载一律套 asyncio.wait_for
（宿主默认超时高达 1800 秒，插件层必须自己兜住）；任何失败只降级成一行文字提示，
绝不阻断派单。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable

from .utils import as_bool, as_int, bridge_log

# 宿主默认下载超时 1800 秒，插件层必须自己包超时
MEDIA_TIMEOUT_SECONDS = 15.0
FILE_TIMEOUT_SECONDS = 30.0

# 插件自己注入对话的块，回读历史时要跳过，避免把刚派出去的结果又塞回去
INJECTED_PREFIXES = (
    "[OpenBot 后台回传",
    "[OpenBot 主动推送",
    "[OpenBot 静默私聊",
    "[OpenBot 私信回传",
    "[免打扰时段已静默留档",
    "[OpenBot 批次汇总",
)

GIF_MAGICS = (b"GIF87a", b"GIF89a")

_MEDIA_KINDS = ("image", "record", "video", "file")
_MEDIA_LABELS = {"image": "图片", "record": "语音", "video": "视频", "file": "文件"}

# 文本里的敏感赋值（token=xxx / "api_key": "xxx" / Authorization: Bearer xxx / Bearer xxx）一律打码
# 键名两侧不能用 \b：_ 属于单词字符，access_token / refresh_token / client_secret / bot_token
# 这类下划线键名会全部漏掉；JSON 的引号键（"token": "abc"）也必须能命中。
_SENSITIVE_KEY_CORE = (
    r"(?:token|secret|password|passwd|api[_-]?key|apikey|authorization|cookie|"
    r"credential|session[_-]?id|access[_-]?key|private[_-]?key)"
)
_SENSITIVE_ASSIGN_RE = re.compile(
    r"(?i)((?<![A-Za-z0-9])[A-Za-z0-9_.\-]*"
    + _SENSITIVE_KEY_CORE
    + r"[A-Za-z0-9_.\-]*[\"']?\s*[:=：]\s*(?:(?:Bearer|Basic)\s+)?)"
    r"(\"[^\"]*\"|'[^']*'|[^\s,;，；)）]+)"
)
_BEARER_RE = re.compile(r"(?i)(\b(?:Bearer|Basic)\s+)[A-Za-z0-9._\-+/=]{6,}")
# 中文键名（令牌：xxx / 密钥是 xxx）；值必须不是中文，避免把「密钥是什么」这种普通问句打码
_SENSITIVE_CN_ASSIGN_RE = re.compile(
    r"((?:访问令牌|刷新令牌|令牌|密钥|口令|密码)\s*(?:[:=：]|是)\s*)"
    r"([^\s,;，；)）\"'一-鿿]{3,})"
)
# 裸 JWT（没有 Bearer 前缀的三段式）
_BARE_JWT_RE = re.compile(
    r"\beyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}"
)

# 宿主或外部插件注入对话历史的系统提醒标签（如 <system_reminder>...</system_reminder>），摘要时剔除
_SYSTEM_REMINDER_RE = re.compile(
    r"(?is)<system[_-]reminder\b[^>]*>.*?</system[_-]reminder>"
)


def _kind(component: Any) -> str:
    """组件类型名（小写），兼容宿主各版本的类名。"""
    try:
        return str(type(component).__name__ or "").strip().lower()
    except Exception:  # noqa: BLE001
        return ""


def _truncate(text: str, limit: int) -> str:
    body = str(text or "").strip()
    limit = max(1, int(limit))
    if len(body) <= limit:
        return body
    return f"{body[:limit].rstrip()}…（共 {len(body)} 字）"


def redact_sensitive(text: str) -> str:
    """把文本里的密钥类赋值打码，只保留键名。"""
    body = str(text or "")
    if not body:
        return ""
    body = _SENSITIVE_ASSIGN_RE.sub(lambda m: f"{m.group(1)}***", body)
    body = _SENSITIVE_CN_ASSIGN_RE.sub(lambda m: f"{m.group(1)}***", body)
    body = _BEARER_RE.sub(lambda m: f"{m.group(1)}***", body)
    body = _BARE_JWT_RE.sub("***", body)
    return body


def strip_system_tags(text: str) -> str:
    """剔除宿主注入的 <system_reminder> 系统提醒标签，保留真实对话正文。"""
    body = str(text or "")
    if not body:
        return ""
    cleaned = _SYSTEM_REMINDER_RE.sub("", body)
    cleaned = re.sub(r"[ \t]+\n", "\n", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def _is_gif_sync(path: str) -> bool:
    if str(path or "").lower().endswith(".gif"):
        return True
    try:
        with open(path, "rb") as handle:
            return handle.read(6) in GIF_MAGICS
    except OSError:
        return False


def _outline_chain(chain: Iterable[Any]) -> str:
    """把组件链拼成一行文字，媒体用占位符代替。"""
    parts: list[str] = []
    for item in chain or []:
        kind = _kind(item)
        if kind == "plain":
            text = str(getattr(item, "text", "") or "").strip()
            if text:
                parts.append(text)
        elif kind == "image":
            parts.append("[图片]")
        elif kind == "record":
            parts.append("[语音]")
        elif kind == "video":
            parts.append("[视频]")
        elif kind == "file":
            name = str(getattr(item, "name", "") or "").strip()
            parts.append(f"[文件:{name}]" if name else "[文件]")
        elif kind == "face":
            parts.append(f"[表情:{getattr(item, 'id', '')}]")
        elif kind == "at":
            parts.append(f"@{getattr(item, 'qq', '')}")
        elif kind == "reply":
            parts.append("[引用]")
    return " ".join(parts).strip()


@dataclass
class InboundContext:
    """一次入站上下文组装的结果。"""

    user_text: str
    reference_block: str = ""
    attachment_block: str = ""
    history_block: str = ""
    media_paths: list[str] = field(default_factory=list)
    full_text: str = ""


class InboundBuilder:
    """按配置从事件里提取引用 / 媒体 / 历史，拼成最终派单文本。"""

    def __init__(
        self,
        cfg: Callable[[str, str, Any], Any],
        *,
        conv_manager: Callable[[], Any] | None = None,
    ) -> None:
        self._cfg = cfg
        self._conv_manager = conv_manager

    # ------------------------------------------------------------------
    # 配置
    # ------------------------------------------------------------------
    def _switch(self, key: str) -> bool:
        # 不能用 bool()：配置里写 "false" / "0" 会被当成开启
        return as_bool(self._cfg("inbound", key, True), True)

    def reference_enabled(self) -> bool:
        return self._switch("enable_reference")

    def media_enabled(self) -> bool:
        return self._switch("enable_media")

    def history_enabled(self) -> bool:
        return self._switch("enable_history")

    def enabled(self) -> bool:
        return (
            self.reference_enabled()
            or self.media_enabled()
            or self.history_enabled()
        )

    def _int(self, key: str, default: int, minimum: int, maximum: int) -> int:
        # 合法的 0 不能被默认值吞掉，非法值才退回 default
        value = as_int(self._cfg("inbound", key, default), default)
        return max(minimum, min(maximum, value))

    # ------------------------------------------------------------------
    # 对外入口
    # ------------------------------------------------------------------
    async def build(self, event: Any, user_text: str) -> InboundContext:
        """组装入站上下文；任何异常都退回原文，绝不阻断派单。"""
        base = str(user_text or "")
        ctx = InboundContext(user_text=base, full_text=base)
        if not self.enabled() or event is None:
            return ctx
        try:
            components = self._components(event)
        except Exception as exc:  # noqa: BLE001
            bridge_log("warning", "inbound components failed", error=str(exc))
            return ctx

        reference_block = ""
        reply_chain: list[Any] = []
        if self.reference_enabled():
            try:
                reference_block, reply_chain = await self._extract_reference(
                    components, self._int("max_ref_chars", 500, 100, 2000)
                )
            except Exception as exc:  # noqa: BLE001
                bridge_log("warning", "inbound reference failed", error=str(exc))

        attachment_block = ""
        if self.media_enabled():
            try:
                attachment_block, paths = await self._collect_media(
                    [*components, *reply_chain],
                    self._int("media_max_files", 9, 1, 20),
                )
                ctx.media_paths = paths
            except Exception as exc:  # noqa: BLE001
                bridge_log("warning", "inbound media failed", error=str(exc))

        history_block = ""
        if self.history_enabled():
            try:
                history_block = await self._history_block(
                    str(getattr(event, "unified_msg_origin", "") or ""),
                    self._int("max_history_messages", 5, 1, 20),
                    self._int("max_history_chars", 800, 200, 3000),
                )
            except Exception as exc:  # noqa: BLE001
                bridge_log("warning", "inbound history failed", error=str(exc))

        ctx.reference_block = reference_block
        ctx.attachment_block = attachment_block
        ctx.history_block = history_block
        ctx.full_text = self._assemble(
            base, reference_block, attachment_block, history_block
        )
        return ctx

    # ------------------------------------------------------------------
    # 组件与引用
    # ------------------------------------------------------------------
    @staticmethod
    def _components(event: Any) -> list[Any]:
        getter = getattr(event, "get_messages", None)
        if callable(getter):
            try:
                items = getter()
                if isinstance(items, list) and items:
                    return list(items)
            except Exception:  # noqa: BLE001
                pass
        message_obj = getattr(event, "message_obj", None)
        return list(getattr(message_obj, "message", None) or [])

    async def _extract_reference(
        self, components: Iterable[Any], max_chars: int
    ) -> tuple[str, list[Any]]:
        """找被引用消息：文字取 message_str，为空时遍历 chain 拼占位。"""
        for component in components or []:
            if _kind(component) != "reply":
                continue
            chain = list(getattr(component, "chain", None) or [])
            text = str(getattr(component, "message_str", "") or "").strip()
            if not text:
                text = _outline_chain(chain)
            sender = str(getattr(component, "sender_nickname", "") or "").strip()
            if not sender:
                sender = str(getattr(component, "sender_id", "") or "").strip() or "未知"
            body = _truncate(redact_sensitive(strip_system_tags(text)), max_chars) or "（无文字内容）"
            return f"发言人「{sender}」：{body}", chain
        return "", []

    # ------------------------------------------------------------------
    # 媒体
    # ------------------------------------------------------------------
    async def _collect_media(
        self, components: Iterable[Any], max_files: int
    ) -> tuple[str, list[str]]:
        lines: list[str] = []
        paths: list[str] = []
        seen: set[str] = set()
        for component in components or []:
            if len(lines) >= max_files:
                break
            kind = _kind(component)
            if kind not in _MEDIA_KINDS:
                continue
            label = _MEDIA_LABELS[kind]
            try:
                raw = await self._resolve_media_path(kind, component)
            except Exception as exc:  # noqa: BLE001 - 含超时、过期、下载失败
                bridge_log(
                    "warning",
                    "inbound media degraded",
                    kind=kind,
                    error=f"{type(exc).__name__}: {exc}",
                )
                lines.append(f"- [{label}下载失败/已过期]")
                continue
            path = str(raw or "").strip()
            if not path:
                lines.append(f"- [{label}下载失败/已过期]")
                continue
            absolute = os.path.abspath(path)
            if absolute in seen:
                continue
            seen.add(absolute)
            paths.append(absolute)
            if kind == "image" and await asyncio.to_thread(_is_gif_sync, absolute):
                label = "GIF动图"
            # 组件已经成功交出路径：照常给出绝对路径，只在文件确实读不到时补一句提醒
            exists = await asyncio.to_thread(os.path.isfile, absolute)
            missing = "" if exists else "（文件不存在或已过期）"
            if kind == "file":
                name = (
                    str(getattr(component, "name", "") or "").strip()
                    or Path(absolute).name
                )
                lines.append(f"- [文件] {name} -> {absolute}{missing}")
            else:
                lines.append(f"- [{label}] {absolute}{missing}")
        if not lines:
            return "", []
        header = "以下为本机绝对路径，可直接读取文件内容："
        return header + "\n" + "\n".join(lines), paths

    @staticmethod
    async def _resolve_media_path(kind: str, component: Any) -> str:
        if kind == "file":
            # 异步上下文里严禁读 File.file 属性（会拒下载并返回空串）；绝不传 allow_return_url
            getter = getattr(component, "get_file", None)
            if not callable(getter):
                raise ValueError("File 组件没有 get_file()")
            return await asyncio.wait_for(getter(), timeout=FILE_TIMEOUT_SECONDS)
        convert = getattr(component, "convert_to_file_path", None)
        if not callable(convert):
            raise ValueError(f"{kind} 组件没有 convert_to_file_path()")
        return await asyncio.wait_for(convert(), timeout=MEDIA_TIMEOUT_SECONDS)

    # ------------------------------------------------------------------
    # 近期对话历史（只读、零副作用）
    # ------------------------------------------------------------------
    async def _history_block(self, umo: str, max_messages: int, max_chars: int) -> str:
        if not umo or self._conv_manager is None:
            return ""
        try:
            conv_mgr = self._conv_manager()
        except Exception:  # noqa: BLE001
            conv_mgr = None
        if conv_mgr is None:
            return ""
        getter = getattr(conv_mgr, "get_curr_conversation_id", None)
        get_conv = getattr(conv_mgr, "get_conversation", None)
        if not callable(getter) or not callable(get_conv):
            return ""
        # 只读快照：绝不 new_conversation、绝不抢会话锁、绝不写对话
        cid = await getter(umo)
        if not str(cid or "").strip():
            return ""
        conv = await get_conv(umo, cid, create_if_not_exists=False)
        if conv is None:
            return ""
        items = self._parse_history(getattr(conv, "history", None))
        if not items:
            return ""
        item_limit = max(60, max_chars // 2)
        picked: list[str] = []
        total = 0
        for item in reversed(items):
            line = self._history_line(item, item_limit)
            if not line:
                continue
            if picked and total + len(line) > max_chars:
                break
            picked.append(line)
            total += len(line)
            if len(picked) >= max_messages:
                break
        if not picked:
            return ""
        return "\n".join(reversed(picked))

    @staticmethod
    def _parse_history(raw: Any) -> list[dict[str, Any]]:
        if isinstance(raw, list):
            return [item for item in raw if isinstance(item, dict)]
        if isinstance(raw, str):
            if not raw.strip():
                return []
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                return []
            if isinstance(parsed, list):
                return [item for item in parsed if isinstance(item, dict)]
        return []

    @staticmethod
    def _history_line(item: dict[str, Any], item_limit: int) -> str:
        role = str(item.get("role") or "").strip().lower()
        if role not in ("user", "assistant"):
            return ""
        if item.get("_no_save") or item.get("_turn_continuation"):
            return ""
        if role == "assistant" and item.get("tool_calls"):
            return ""

        content = item.get("content")
        if isinstance(content, list):
            parts: list[str] = []
            for part in content:
                if not isinstance(part, dict):
                    continue
                if part.get("_no_save"):
                    continue
                ptype = str(part.get("type") or "").strip().lower()
                if ptype == "text":
                    text = str(part.get("text") or "").strip()
                    if text:
                        parts.append(text)
                elif ptype == "image_url":
                    parts.append("[图片]")
                elif ptype == "audio_url":
                    parts.append("[语音]")
                # think 思考链与 base64 长串一律跳过
            body = " ".join(parts).strip()
        else:
            body = str(content or "").strip()
        body = strip_system_tags(body)
        if not body:
            return ""
        if body.startswith(INJECTED_PREFIXES):
            return ""
        body = redact_sensitive(body)
        who = "用户" if role == "user" else "宿主主代理"
        return f"{who}：{_truncate(body, item_limit)}"

    # ------------------------------------------------------------------
    # 拼装
    # ------------------------------------------------------------------
    @staticmethod
    def _assemble(
        user_text: str, reference_block: str, attachment_block: str, history_block: str
    ) -> str:
        if not (reference_block or attachment_block or history_block):
            # 零侵入：没有任何附加内容时原样返回
            return user_text
        parts = [f"[用户问题]\n{user_text}".rstrip()]
        if reference_block:
            parts.append(f"[引用消息]\n{reference_block}")
        if attachment_block:
            parts.append(f"[附件文件]\n{attachment_block}")
        if history_block:
            parts.append(f"[近期对话摘要]\n{history_block}")
        return "\n\n".join(parts)


async def build_inbound_context(
    event: Any,
    user_text: str,
    *,
    cfg: Callable[[str, str, Any], Any],
    conv_manager: Callable[[], Any] | None = None,
) -> InboundContext:
    """便捷入口：等价于 InboundBuilder(cfg, conv_manager=...).build()。"""
    return await InboundBuilder(cfg, conv_manager=conv_manager).build(event, user_text)


__all__ = [
    "InboundBuilder",
    "InboundContext",
    "build_inbound_context",
    "redact_sensitive",
    "strip_system_tags",
    "FILE_TIMEOUT_SECONDS",
    "MEDIA_TIMEOUT_SECONDS",
]
