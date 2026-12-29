"""OpenBot Bridge — 把 AstrBot 的消息转给本机 OpenBot 智能体，并把回答转回 IM 平台。

数据流：
    IM 平台 -> AstrBot 事件 -> 本插件 -> OpenBot 本地脚本 API -> 智能体
    智能体回答 -> 后台任务 -> 本插件 -> context.send_message -> IM 平台

OpenBot 侧使用「本地脚本 API」（Local scripts）：
    POST {base}/v1/agents/{agentId}/messages          投递消息，返回 deliveryId
    GET  {base}/v1/agents/{agentId}/deliveries/{id}   轮询该次投递的回答
    GET  {base}/v1/agents/{agentId}/pending           智能体是否在等人审批/提问/接管
    GET  {base}/v1/agents                             列出开启了该权限的智能体

模块划分见 bridge/：utils（切分与日志）、client（接口客户端）、
tasks（在途任务）、callback（反向工具回调服务）。
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import time
from pathlib import Path
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.star import Context, Star

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None  # type: ignore[assignment]

try:
    from astrbot.core.agent.mcp_client import MCPTool
except ImportError:  # pragma: no cover
    MCPTool = None  # type: ignore[assignment,misc]

try:
    from astrbot.core.skills.skill_manager import SkillManager
    from astrbot.core.utils.astrbot_path import get_astrbot_skills_path
except ImportError:  # pragma: no cover
    SkillManager = None  # type: ignore[assignment,misc]
    get_astrbot_skills_path = None  # type: ignore[assignment]

try:
    from astrbot.core.agent.run_context import ContextWrapper
    from astrbot.core.astr_agent_context import AstrAgentContext
except ImportError:  # pragma: no cover - 兼容简化测试环境
    ContextWrapper = None  # type: ignore[assignment,misc]
    AstrAgentContext = None  # type: ignore[assignment,misc]

try:
    # 宿主主代理每一轮从准备到写历史都持有这把会话锁；上下文同步也拿它，避免撞车
    from astrbot.core.utils.session_lock import (
        session_lock_manager as _host_session_locks,
    )
except ImportError:  # pragma: no cover - 老版本 AstrBot
    _host_session_locks = None  # type: ignore[assignment]

# 会话锁：先试探 0.05 秒，忙就转后台最多等 10 分钟
CTX_SYNC_LOCK_PROBE_SECONDS = 0.05
CTX_SYNC_LOCK_WAIT_SECONDS = 600.0

try:
    from astrbot.core.star.filter.command import GreedyStr
except ImportError:  # pragma: no cover - 老版本 AstrBot
    GreedyStr = str  # type: ignore[assignment,misc]

from .bridge.batcher import quiet_degraded
from .bridge.callback import CallbackServer, _SyntheticEvent
from .bridge.client import OpenBotClient, pending_summary
from .bridge.dashboard import BridgeDashboardService
from .bridge.inbound import InboundBuilder
from .bridge.relay import RelayDispatcher, default_delivery_mode
from .bridge.tasks import TaskManager, TaskRecord
from .bridge.utils import (
    CLIENT_MESSAGE_PREFIX,
    MAX_CHUNK_SIZE,
    PLUGIN_NAME,
    VALID_DELIVERY_MODES,
    VERSION,
    as_bool,
    as_float,
    as_int,
    _default_automation_dir,
    _default_callback_dir,
    bridge_log,
    clamp_relay_max_chars,
    clamp_relay_timeout,
    clamp_sync_context_chars,
    clamp_sync_hard_cap,
    format_context_snippet,
    is_conversation_conflict,
    normalize_delivery_mode,
    plugin_data_dir,
    recent_audit,
    short_id,
    split_text,
    text_hash,
    uptime_text,
)

USAGE_TEXT = (
    "用法：/ask <问题>\n"
    "/ask @Kimi <问题>        指定智能体\n"
    "/ask all <问题>          问所有已开启 Local scripts 的智能体（仅管理员，默认最多 3 个）\n"
    "/ask tasks               查看本会话任务列表\n"
    "/ask last                查看最近一次任务与回答摘要\n"
    "/ask cancel [编号|all]   停止任务（不带编号=停止本会话全部）\n"
    "/ask diag                诊断：连接、任务、回调、审计\n"
    "/ask status              查看桥接状态\n"
    "/ask umo                 查看当前会话 UMO"
)

# 兼容旧名字（部分代码/测试会 import）
__all__ = [
    "OpenBotBridgePlugin",
    "USAGE_TEXT",
    "PLUGIN_NAME",
    "CLIENT_MESSAGE_PREFIX",
    "MAX_CHUNK_SIZE",
    "split_text",
    "_SyntheticEvent",
    "_extract_tool_output",
    "_default_automation_dir",
    "_default_callback_dir",
]


def _extract_tool_output(value: Any) -> str:
    """把 AstrBot 工具的各种返回值统一转成纯文本。"""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    get_plain = getattr(value, "get_plain_text", None)
    if callable(get_plain):
        try:
            text = str(get_plain() or "").strip()
            if text:
                return text
        except Exception:  # noqa: BLE001
            pass
    content = getattr(value, "content", None)
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            item_text = getattr(item, "text", None)
            if item_text is not None:
                parts.append(str(item_text))
            elif isinstance(item, dict) and "text" in item:
                parts.append(str(item["text"]))
            else:
                parts.append(str(item))
        joined = "\n".join(part for part in parts if part).strip()
        if getattr(value, "isError", False) and joined and not joined.startswith("[MCP Error]"):
            return f"[MCP Error] {joined}"
        return joined
    if isinstance(value, (dict, list)):
        try:
            return json.dumps(value, ensure_ascii=False, indent=2)
        except Exception:  # noqa: BLE001
            return str(value)
    return str(value)


class OpenBotBridgePlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig | None = None):
        super().__init__(context)
        # 传空字典时不能退化成无参 AstrBotConfig()，那会去读全局 cmd_config.json
        self.config = config if config is not None else {}
        self._boot_at = time.time()

        self._last_event: Any = None
        self._last_event_ts = 0.0
        self._event_map: dict[str, tuple[Any, float]] = {}

        self.client = OpenBotClient(self._automation_dir, self._cfg)
        # relay：私信唤醒宿主主代理（宿主主代理），由她用自己的口吻转述后台结果
        self.relay = RelayDispatcher(self, self._cfg)
        self.tasks = TaskManager(
            self.client,
            self._cfg,
            self._send_chain,
            sync_context=self._sync_to_context,
            relay_handler=self.relay.relay,
        )
        # v1.7.0：入站上下文（引用 / 媒体 / 历史）与批次汇聚（挂在任务管理器上）
        self.inbound = InboundBuilder(self._cfg, conv_manager=self._conversation_manager)
        self.batcher = self.tasks.batcher
        # 上下文写入的短窗口去重：(umo, 内容摘要) -> 写入时间
        self._ctx_sync_seen: dict[tuple[str, str], float] = {}
        self._ctx_sync_window = 60.0
        self.callback = CallbackServer(self, self.client, self.tasks, self._cfg, VERSION)
        self.dashboard = BridgeDashboardService(self)
        self._register_web_apis()

        try:
            asyncio.get_running_loop()
            if as_bool(self._cfg("callback", "enable_tool_callback", True), True):
                self.tasks.spawn(self.callback.ensure(), label="callback-start")
        except RuntimeError:
            # 事件循环还没起来时，交给 initialize()
            pass

    async def initialize(self) -> None:
        if as_bool(self._cfg("callback", "enable_tool_callback", True), True):
            await self.callback.ensure()
        restored = await self.tasks.restore()
        if restored:
            logger.info("[openbot-bridge] 已恢复 %d 个未完成任务，继续等待回答", restored)

    # ------------------------------------------------------------------
    # 配置读取
    # ------------------------------------------------------------------
    def _cfg(self, group: str, key: str, default: Any = None) -> Any:
        try:
            value = self.config.get(group, {}).get(key, default)
        except Exception:  # noqa: BLE001
            value = default
        return default if value is None else value

    def _conversation_manager(self) -> Any:
        """宿主的对话管理器；入站历史只读取快照，绝不写入。"""
        return getattr(self.context, "conversation_manager", None) or getattr(
            self.context, "conversations", None
        )

    async def _inbound_payload(self, event: AstrMessageEvent, text: str) -> str:
        """给派单文本附上引用 / 媒体 / 近期历史；任何异常都退回原文，绝不阻断派单。"""
        try:
            ctx = await self.inbound.build(event, text)
            return ctx.full_text or text
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 组装入站上下文失败（按原文派发）：%s", exc)
            return text

    def _automation_dir(self) -> Path:
        raw = str(self._cfg("openbot", "automation_dir", "") or "").strip()
        return Path(raw) if raw else _default_automation_dir()

    def _base_url(self) -> str:
        return self.client.connection_info().get("base_url", "")

    # ------------------------------------------------------------------
    # 权限控制
    # ------------------------------------------------------------------
    def _is_authorized(self, event: AstrMessageEvent) -> bool:
        """统一鉴权：管理员、发送者白名单、会话白名单三者任一命中即放行。"""
        only_admin = as_bool(self._cfg("bridge_general", "only_admin", True), True)
        sender_ids = [
            str(x).strip()
            for x in (self._cfg("bridge_general", "allowed_sender_ids", []) or [])
            if str(x).strip()
        ]
        umos = [
            str(x).strip()
            for x in (self._cfg("bridge_general", "allowed_umos", []) or [])
            if str(x).strip()
        ]

        if only_admin:
            try:
                if event.is_admin():
                    return True
            except Exception:  # noqa: BLE001
                pass
        elif not sender_ids and not umos:
            # 非管理员模式且两个白名单都为空：等于对所有人开放
            return True

        if sender_ids:
            try:
                if str(event.get_sender_id()) in sender_ids:
                    return True
            except Exception:  # noqa: BLE001
                pass
        if umos:
            try:
                if str(event.unified_msg_origin) in umos:
                    return True
            except Exception:  # noqa: BLE001
                pass
        return False

    # ------------------------------------------------------------------
    # 兼容层：旧方法名委托到新模块
    # ------------------------------------------------------------------
    async def _request(
        self, method: str, path: str, *, json_body: dict | None = None
    ) -> tuple[int, Any]:
        return await self.client.request(method, path, json_body)

    async def _list_agents(self, force_refresh: bool = False) -> list[dict[str, Any]]:
        return await self.client.list_agents(force_refresh=force_refresh)

    async def _send_message(self, agent_id: str, text: str) -> str:
        return await self.client.send_message(agent_id, text)

    async def _get_pending(self, agent_id: str) -> dict[str, Any]:
        return await self.client.get_pending(agent_id)

    @staticmethod
    def _pending_summary(pending: dict[str, Any]) -> str:
        return pending_summary(pending)

    async def _await_answer(
        self,
        agent_id: str,
        delivery_id: str,
        *,
        on_pending: Any = None,
        timeout_override: float | None = None,
    ) -> str:
        return await self.client.await_answer(
            agent_id,
            delivery_id,
            on_pending=on_pending,
            timeout=timeout_override,
        )

    async def _push_text(self, umo: str, text: str) -> None:
        await self.tasks.push_text(umo, text)

    async def _send_chain(self, umo: str, chain: MessageChain) -> None:
        await self.context.send_message(umo, chain)

    # ------------------------------------------------------------------
    # 上下文同步：后台回传 / 主动推送后，把已发出的内容写回对话历史
    # ------------------------------------------------------------------
    async def _sync_to_context(
        self,
        umo: str,
        content: str,
        *,
        message_id: str | None = None,
        force: bool = False,
    ) -> bool:
        """把已发给用户（或静默私聊）的内容写入当前对话（role=user），失败绝不影响 IM 发送。"""
        if not force and not as_bool(
            self._cfg("bridge_general", "sync_push_to_context", True), True
        ):
            return False
        umo = str(umo or "").strip()
        text = str(content or "").strip()
        if not umo or not text:
            return False
        max_chars = clamp_sync_context_chars(
            self._cfg("bridge_general", "sync_context_max_chars", 2000)
        )
        note = format_context_snippet(text, max_chars)
        if not note:
            return False

        digest = text_hash(note)
        key = (umo, digest)
        now = time.monotonic()
        last_seen = self._ctx_sync_seen.get(key)
        if last_seen is not None and (now - last_seen) < self._ctx_sync_window:
            return False

        if _host_session_locks is None:
            return await self._write_context(umo, note, key, digest, message_id)

        # 宿主主代理这一轮还没写完历史时插入消息，会让她这轮写历史时报 ConversationConflictError。
        # 用 async with + asyncio.timeout(probe) 保证拿到锁后解除超时且 100% 自动释放锁，
        # 绝不因超时竞态导致会话锁泄漏；会话忙时转后台排队，不阻塞调用方。
        acquired = False
        try:
            async with asyncio.timeout(CTX_SYNC_LOCK_PROBE_SECONDS) as timer:
                async with _host_session_locks.acquire_lock(umo):
                    acquired = True
                    timer.reschedule(None)
                    return await self._write_context(umo, note, key, digest, message_id)
        except TimeoutError:
            if acquired:
                return False
            self._ctx_sync_seen[key] = time.monotonic()
            bridge_log("debug", "context sync deferred", umo=umo, reason="session busy")
            self._spawn(
                self._write_context_when_idle(umo, note, key, digest, message_id)
            )
            return True
        except Exception as exc:  # noqa: BLE001
            if acquired:
                return False
            bridge_log("warning", "session lock unavailable", umo=umo, error=str(exc))
            return await self._write_context(umo, note, key, digest, message_id)

    async def _write_context_when_idle(
        self,
        umo: str,
        note: str,
        key: tuple[str, str],
        digest: str,
        message_id: str | None,
    ) -> bool:
        """会话忙时的后台补写：等宿主这一轮结束（最多 10 分钟）再写。"""
        acquired = False
        try:
            async with asyncio.timeout(CTX_SYNC_LOCK_WAIT_SECONDS) as timer:
                async with _host_session_locks.acquire_lock(umo):
                    acquired = True
                    timer.reschedule(None)
                    ok = await self._write_context(umo, note, key, digest, message_id)
                    if not ok:
                        self._ctx_sync_seen.pop(key, None)
                    return ok
        except TimeoutError:
            if not acquired:
                self._ctx_sync_seen.pop(key, None)
                logger.warning("[openbot-bridge] 会话长时间忙碌，放弃写对话上下文（不影响回发）")
            return False
        except asyncio.CancelledError:
            self._ctx_sync_seen.pop(key, None)
            raise
        except Exception as exc:  # noqa: BLE001
            self._ctx_sync_seen.pop(key, None)
            logger.warning("[openbot-bridge] 延后写对话上下文失败（不影响回发）：%s", exc)
            return False

    async def _write_context(
        self,
        umo: str,
        note: str,
        key: tuple[str, str],
        digest: str,
        message_id: str | None,
    ) -> bool:
        """实际写入（调用方负责会话锁）。"""
        try:
            conv_mgr = getattr(self.context, "conversation_manager", None) or getattr(
                self.context, "conversations", None
            )
            if conv_mgr is None:
                bridge_log("warning", "context sync skipped", umo=umo, reason="no conv mgr")
                return False
            getter = getattr(conv_mgr, "get_curr_conversation_id", None)
            cid = await getter(umo) if callable(getter) else None
            cid = str(cid or "").strip()
            if not cid:
                # 没有当前对话就不新建，避免干扰伙伴插件的窗口初始化
                bridge_log("debug", "context sync skipped", umo=umo, reason="no cid")
                return False

            append = getattr(conv_mgr, "append_message", None)
            if callable(append):
                stable_mid = message_id or f"openbot-bridge:{short_id(4)}:{digest}"
                ok = await self._append_context_with_retry(
                    append, note, cid, stable_mid
                )
                if ok:
                    done_at = time.monotonic()
                    self._ctx_sync_seen[key] = done_at
                    self._prune_ctx_sync_seen(done_at)
                return ok

            ok = await self._append_context_legacy(conv_mgr, umo, cid, note)
            if ok:
                done_at = time.monotonic()
                self._ctx_sync_seen[key] = done_at
                self._prune_ctx_sync_seen(done_at)
            return ok
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 写对话上下文失败（不影响回发）：%s", exc)
            bridge_log("warning", "context sync failed", umo=umo, error=str(exc))
            return False

    async def _append_context_with_retry(
        self,
        append: Any,
        note: str,
        cid: str,
        message_id: str,
    ) -> bool:
        """冲突重试用同一个 message_id，宿主按 event_id 幂等重放。"""
        delays = (0.05, 0.15, 0.3)
        for attempt in range(len(delays) + 1):
            try:
                await append(note, cid=cid, message_id=message_id)
                return True
            except Exception as exc:  # noqa: BLE001
                if not is_conversation_conflict(exc):
                    raise
                if "already has different content" in str(exc).lower():
                    logger.warning(
                        "[openbot-bridge] 对话上下文写入命中同 ID 内容冲突，跳过重试：%s",
                        exc,
                    )
                    return False
                if attempt >= len(delays):
                    logger.warning(
                        "[openbot-bridge] 对话上下文写入冲突重试已用尽：%s", exc
                    )
                    return False
                await asyncio.sleep(delays[attempt])
        return False

    async def _append_context_legacy(
        self,
        conv_mgr: Any,
        umo: str,
        cid: str,
        note: str,
    ) -> bool:
        """旧版 AstrBot 没有 append_message，回退到整段 history 更新。"""
        get_conv = getattr(conv_mgr, "get_conversation", None)
        update_conv = getattr(conv_mgr, "update_conversation", None)
        if not callable(get_conv) or not callable(update_conv):
            bridge_log("warning", "context sync skipped", umo=umo, reason="no api")
            return False
        conv = await get_conv(umo, cid, create_if_not_exists=False)
        if conv is None:
            return False
        raw_history = getattr(conv, "history", None)
        if isinstance(raw_history, str):
            try:
                parsed = json.loads(raw_history) if raw_history.strip() else []
            except json.JSONDecodeError:
                logger.warning("[openbot-bridge] 旧版对话历史 JSON 解析失败，跳过同步")
                return False
            if not isinstance(parsed, list):
                return False
            history = list(parsed)
        elif isinstance(raw_history, list):
            history = list(raw_history)
        else:
            history = []
        tail = [
            str(item.get("content") or "")
            for item in history[-3:]
            if isinstance(item, dict) and item.get("role") == "user"
        ]
        if note in tail:
            return True
        history.append({"role": "user", "content": note})
        await update_conv(umo, cid, history=history)
        return True

    def _prune_ctx_sync_seen(self, now: float) -> None:
        if len(self._ctx_sync_seen) < 128:
            return
        expired = [
            key
            for key, ts in self._ctx_sync_seen.items()
            if now - ts >= self._ctx_sync_window
        ]
        for key in expired:
            self._ctx_sync_seen.pop(key, None)

    def _spawn(self, coro: Any) -> asyncio.Task:
        return self.tasks.spawn(coro)

    def _spawn_watch(self, record: TaskRecord) -> asyncio.Task:
        return self.tasks.spawn_watch(record)

    # ------------------------------------------------------------------
    # 智能体选择
    # ------------------------------------------------------------------
    def _pick_agents(
        self, agents: list[dict[str, Any]], hint: str
    ) -> tuple[list[dict[str, Any]], str]:
        """按 @名字 或配置里的默认目标挑选智能体。

        返回 (匹配到的智能体列表, 失败原因)。多义匹配不猜，直接让用户写清楚，
        免得把任务错发给非预期助手。
        """
        hint = (hint or "").strip()
        names = "、".join(str(agent.get("name")) for agent in agents)
        if hint:
            low = hint.lower()
            if low == "all":
                return list(agents), ""
            exact = [
                agent
                for agent in agents
                if str(agent.get("name", "")).lower() == low
                or str(agent.get("id", "")).lower() == low
            ]
            if exact:
                return exact, ""
            partial = [
                agent
                for agent in agents
                if low in str(agent.get("name", "")).lower()
                or low in str(agent.get("id", "")).lower()
            ]
            if len(partial) == 1:
                return partial, ""
            if len(partial) > 1:
                matched = "、".join(str(agent.get("name")) for agent in partial)
                return (
                    [],
                    f"「{hint}」匹配到多个助手：{matched}。请写全名，或用 /ask @全名 指定。",
                )
            return [], f"没找到名为 {hint} 的智能体。当前可用：{names}"

        default = str(self._cfg("bridge_general", "target_agent", "") or "").strip()
        if default:
            low = default.lower()
            matched = [
                agent
                for agent in agents
                if str(agent.get("name", "")).lower() == low
                or str(agent.get("id", "")).lower() == low
            ]
            if matched:
                return matched[:1], ""
            return (
                [],
                f"默认智能体「{default}」未开启 Local scripts（不会自动改派给其他助手）。"
                f"请先在 OpenBot 为「{default}」开启 Local scripts，或显式指定可用助手：{names}",
            )
        if len(agents) == 1:
            return list(agents), ""
        return (
            [],
            f"有多个智能体可用：{names}。请用 /ask @名字 指定其中一个，"
            "或在插件配置 bridge_general.target_agent 里设默认目标。",
        )

    # ------------------------------------------------------------------
    # 事件上下文记忆（供反向工具回调复用真实会话）
    # ------------------------------------------------------------------
    def _record_event(self, event: Any) -> None:
        if event is None:
            return
        now = time.time()
        self._last_event = event
        self._last_event_ts = now
        umo = str(getattr(event, "unified_msg_origin", "") or "")
        if umo:
            self._event_map[umo] = (event, now)
            if len(self._event_map) > 200:
                oldest = min(self._event_map.items(), key=lambda item: item[1][1])
                self._event_map.pop(oldest[0], None)

    def has_active_event(self) -> bool:
        return self._last_event is not None

    def event_for(self, umo: str = "", sender_id: str = "") -> Any:
        """按会话优先取真实事件；拿不到就给最小权限的合成事件。"""
        ttl = as_float(self._cfg("callback", "event_ttl_seconds", 600), 600.0)
        now = time.time()
        for key, (_, stamp) in list(self._event_map.items()):
            if now - stamp > ttl:
                self._event_map.pop(key, None)

        if umo:
            hit = self._event_map.get(umo)
            if hit is not None and now - hit[1] <= ttl:
                return hit[0]
        if not umo and self._last_event is not None and now - self._last_event_ts <= ttl:
            return self._last_event
        return _SyntheticEvent(umo=umo, sender_id=sender_id)

    # ------------------------------------------------------------------
    # 入站多模态与上下文
    # ------------------------------------------------------------------
    @staticmethod
    def _sender_name(event: AstrMessageEvent) -> str:
        for getter in ("get_sender_name", "get_sender_nickname"):
            func = getattr(event, getter, None)
            if callable(func):
                try:
                    value = str(func() or "").strip()
                except Exception:  # noqa: BLE001
                    value = ""
                if value:
                    return value
        return ""

    async def _extra_media_text(self, event: AstrMessageEvent) -> str:
        """把图片/语音/文件落成本地路径，附在转发的文本后面。"""
        lines: list[str] = []
        components = getattr(getattr(event, "message_obj", None), "message", None) or []
        for segment in components:
            kind = segment.__class__.__name__.lower()
            try:
                if kind in ("image", "record"):
                    convert = getattr(segment, "convert_to_file_path", None)
                    path = await convert() if callable(convert) else ""
                    if path:
                        label = "图片" if kind == "image" else "语音"
                        lines.append(f"[{label}] {path}")
                elif kind == "file":
                    path = ""
                    getter = getattr(segment, "get_file", None)
                    if callable(getter):
                        path = await getter()
                    if not path:
                        # 不要用 seg.file：它在异步上下文里会拒绡下载并打告警
                        path = str(getattr(segment, "file_", "") or "")
                    name = str(getattr(segment, "name", "") or "")
                    if path:
                        lines.append(f"[文件] {name} {path}".strip())
            except Exception as exc:  # noqa: BLE001
                logger.warning("[openbot-bridge] 读取附件失败：%s", exc)
        return "\n".join(lines)

    def _is_addressed(self, event: AstrMessageEvent) -> bool:
        """群里是否 @ 了机器人（或私聊天然算对话）。"""
        try:
            if event.is_private_chat():
                return True
        except Exception:  # noqa: BLE001
            pass
        try:
            if event.is_wake_up():
                return True
        except Exception:  # noqa: BLE001
            pass
        try:
            self_id = str(event.get_self_id() or "")
            for segment in getattr(event.message_obj, "message", None) or []:
                is_at = segment.__class__.__name__.lower() == "at" or hasattr(
                    segment, "qq"
                )
                if is_at and str(getattr(segment, "qq", "")) == self_id:
                    return True
        except Exception:  # noqa: BLE001
            pass
        return False

    def _decorate_inbound(self, event: AstrMessageEvent, text: str, media: str = "") -> str:
        body = (text or "").strip()
        if media:
            body = f"{body}\n{media}" if body else media
        try:
            if not event.is_private_chat():
                name = self._sender_name(event)
                sender_id = str(event.get_sender_id() or "")
                label = f"{name}({sender_id})" if name else sender_id
                return f"[群聊 {label}] {body}".strip()
        except Exception:  # noqa: BLE001
            pass
        return body

    # ------------------------------------------------------------------
    # 反向回调服务
    # ------------------------------------------------------------------
    async def _ensure_callback_server(self) -> None:
        await self.callback.ensure()

    # ------------------------------------------------------------------
    # 工具 / 技能辅助（供反向回调使用）
    # ------------------------------------------------------------------
    def _is_tool_blocked(self, name: str) -> bool:
        """硬性屏蔽 openbot_* 工具防止套娃死循环，同时支持配置黑名单。"""
        low = (name or "").strip().lower()
        if not low or low.startswith("openbot_"):
            return True
        extra = self._cfg("callback", "blocked_tools", []) or []
        return low in {str(item).strip().lower() for item in extra if str(item).strip()}

    def _get_exposed_tools(self, kind: str = "all") -> list[Any]:
        """读取 AstrBot 当前所有激活且未被屏蔽的插件/MCP FunctionTool。"""
        getter = getattr(self.context, "get_llm_tool_manager", None)
        if not callable(getter):
            return []
        manager = getter()
        if manager is None:
            return []
        func_list = getattr(manager, "func_list", None) or []
        kind_norm = (kind or "all").strip().lower()
        result: list[Any] = []
        for tool in func_list:
            tool_name = str(getattr(tool, "name", "") or "").strip()
            if not bool(getattr(tool, "active", True)) or self._is_tool_blocked(tool_name):
                continue
            is_mcp = self._is_mcp_tool(tool)
            if kind_norm == "mcp" and not is_mcp:
                continue
            if kind_norm == "plugin" and is_mcp:
                continue
            result.append(tool)
        return result

    @staticmethod
    def _is_mcp_tool(tool: Any) -> bool:
        if MCPTool is not None and isinstance(tool, MCPTool):
            return True
        return hasattr(tool, "mcp_server_name") and hasattr(tool, "mcp_tool")

    @staticmethod
    def _serialize_tool(tool: Any) -> dict[str, Any]:
        is_mcp = OpenBotBridgePlugin._is_mcp_tool(tool)
        mcp_tool_obj = getattr(tool, "mcp_tool", None)
        return {
            "name": str(getattr(tool, "name", "")),
            "kind": "mcp" if is_mcp else "plugin",
            "mcp_server": str(getattr(tool, "mcp_server_name", "") or "") if is_mcp else "",
            "mcp_tool_name": str(getattr(mcp_tool_obj, "name", "") or "") if is_mcp else "",
            "description": str(getattr(tool, "description", "") or ""),
            "parameters": getattr(tool, "parameters", None) or {},
        }

    def _get_tool_manager(self) -> Any:
        getter = getattr(self.context, "get_llm_tool_manager", None)
        return getter() if callable(getter) else None

    @staticmethod
    def _get_skill_manager() -> Any:
        if SkillManager is None:
            return None
        return SkillManager()

    @staticmethod
    def _is_valid_skill_name(name: str) -> bool:
        return bool(
            isinstance(name, str)
            and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", name)
            and ".." not in name
        )

    @staticmethod
    def _resolve_skill_path(skill_dir: Path, relative_path: str) -> Path:
        raw = (relative_path or "").strip().replace("\\", "/").lstrip("/")
        if not raw:
            raise ValueError("relative_path 不能为空。")
        parts = Path(raw).parts
        if not parts or any(part in ("", ".", "..") for part in parts):
            raise ValueError(f"非法相对路径：{relative_path}")
        root = skill_dir.resolve()
        target = (root / raw).resolve()
        try:
            target.relative_to(root)
        except ValueError as exc:
            raise ValueError(f"路径越界：{relative_path}") from exc
        return target

    @staticmethod
    def _list_skill_rel_files(skill_dir: Path, limit: int = 80) -> list[str]:
        if not skill_dir.exists() or not skill_dir.is_dir():
            return []
        files: list[str] = []
        for path in sorted(skill_dir.rglob("*")):
            if not path.is_file():
                continue
            parts = path.relative_to(skill_dir).parts
            if any(part == "__pycache__" or part.startswith(".") for part in parts):
                continue
            files.append(path.relative_to(skill_dir).as_posix())
            if len(files) >= limit:
                break
        return files

    @staticmethod
    def _build_skill_markdown(name: str, description: str, instructions: str) -> str:
        body = (instructions or "").strip()
        if body.startswith("---\n") or body.startswith("---\r\n"):
            parts = body.split("---", 2)
            if len(parts) >= 3 and parts[1].strip():
                return body + "\n"
        desc = (description or "").strip() or f"AstrBot skill {name}"
        if yaml is not None:
            front_matter = yaml.safe_dump(
                {"name": name, "description": desc},
                allow_unicode=True,
                sort_keys=False,
                width=1000,
            ).strip()
        else:
            safe_desc = desc.replace('"', '\\"')
            front_matter = f'name: {name}\ndescription: "{safe_desc}"'
        return f"---\n{front_matter}\n---\n\n{body or f'# {name}'}\n"

    @staticmethod
    def _serialize_skill(skill: Any, include_files: bool = True) -> dict[str, Any]:
        skill_path = Path(str(getattr(skill, "path", "") or ""))
        skill_dir = skill_path.parent if skill_path.name.lower() == "skill.md" else skill_path
        item: dict[str, Any] = {
            "name": str(getattr(skill, "name", "")),
            "description": str(getattr(skill, "description", "") or ""),
            "active": bool(getattr(skill, "active", True)),
            "source_type": str(getattr(skill, "source_type", "local_only") or "local_only"),
            "source_label": str(getattr(skill, "source_label", "local") or "local"),
            "readonly": bool(getattr(skill, "readonly", False)),
            "preset": bool(getattr(skill, "preset", False)),
            "plugin_name": str(getattr(skill, "plugin_name", "") or ""),
            "path": str(getattr(skill, "path", "") or ""),
            "dir": str(skill_dir) if str(skill_dir) not in ("", ".") else "",
        }
        if (
            include_files
            and skill_dir.exists()
            and skill_dir.is_dir()
        ):
            item["files"] = OpenBotBridgePlugin._list_skill_rel_files(skill_dir)
        else:
            item["files"] = []
        return item

    def _find_skill_info(self, name: str) -> Any:
        manager = self._get_skill_manager()
        if manager is None:
            return None
        for entry in manager.list_skills(
            active_only=False, runtime="local", include_same_names=False
        ):
            if str(getattr(entry, "name", "")) == name:
                return entry
        return None

    @staticmethod
    def _safe_mcp_transport(cfg: Any) -> str:
        if not isinstance(cfg, dict):
            return "unknown"
        transport = str(cfg.get("transport") or cfg.get("type") or "").strip()
        if transport:
            return transport
        if cfg.get("command"):
            return "stdio"
        if cfg.get("url"):
            return "http"
        return "unknown"

    @staticmethod
    def _is_self_mcp_config(cfg: Any) -> bool:
        """结构化判定：这份 MCP 配置是不是在指回本桥接服务端（防循环）。

        不再对整个 JSON 做子串匹配（注释/描述里出现名字就会误伤，改个文件名又能绕过），
        只看真正决定“跑什么 / 连什么”的字段，并对要执行的 .py 脚本读内容确认。
        """
        if not isinstance(cfg, dict):
            return False

        name_markers = ("astrbot_mcp_server", "astrbot-mcp-server", "astrbot mcp server")
        content_markers = ("astrbot_call_mcp_tool", "astrbot_manage_mcp_server")

        candidates: list[str] = []
        for key in ("command", "url", "endpoint", "base_url", "path", "script"):
            value = cfg.get(key)
            if isinstance(value, str):
                candidates.append(value)
        for key in ("args", "argv", "command_args"):
            value = cfg.get(key)
            if isinstance(value, (list, tuple)):
                candidates.extend(str(item) for item in value if isinstance(item, (str, int, float)))
            elif isinstance(value, str):
                candidates.append(value)
        env = cfg.get("env")
        if isinstance(env, dict):
            candidates.extend(str(item) for item in env.values() if isinstance(item, str))

        for text in candidates:
            low = text.lower().replace("\\", "/")
            if any(marker in low for marker in name_markers):
                return True

        # 改名伪装：把真正要执行的 .py 脚本读开头内容，看是不是本桥接服务端
        for text in candidates:
            raw = text.strip().strip('"').strip("'")
            if not raw.lower().endswith(".py"):
                continue
            try:
                target = Path(raw)
                if not target.is_file():
                    continue
                with target.open("r", encoding="utf-8", errors="ignore") as handle:
                    head = handle.read(200_000)
            except OSError:
                continue
            if any(marker in head for marker in content_markers):
                return True
        return False

    def _build_mcp_servers_summary(self) -> list[dict[str, Any]]:
        manager = self._get_tool_manager()
        if manager is None:
            return []
        raw_cfg = manager.load_mcp_config() if hasattr(manager, "load_mcp_config") else {}
        cfg_servers = raw_cfg.get("mcpServers", {}) if isinstance(raw_cfg, dict) else {}
        runtimes = getattr(manager, "mcp_server_runtime_view", None) or {}

        tools_by_server: dict[str, list[dict[str, Any]]] = {}
        for tool in getattr(manager, "func_list", None) or []:
            if not self._is_mcp_tool(tool):
                continue
            server_name = str(getattr(tool, "mcp_server_name", "") or "")
            if not server_name:
                continue
            tools_by_server.setdefault(server_name, []).append(
                {
                    "full_name": str(getattr(tool, "name", "")),
                    "mcp_tool_name": str(
                        getattr(getattr(tool, "mcp_tool", None), "name", "") or ""
                    ),
                    "active": bool(getattr(tool, "active", True)),
                    "description": str(getattr(tool, "description", "") or ""),
                    "parameters": getattr(tool, "parameters", None) or {},
                }
            )

        all_names = sorted(
            set(cfg_servers.keys()) | set(runtimes.keys()) | set(tools_by_server.keys())
        )
        result: list[dict[str, Any]] = []
        for server_name in all_names:
            server_cfg = (
                cfg_servers.get(server_name) if isinstance(cfg_servers, dict) else None
            )
            runtime = runtimes.get(server_name)
            server_tools = tools_by_server.get(server_name, [])
            result.append(
                {
                    "name": server_name,
                    "active": (
                        as_bool(server_cfg.get("active", True), True)
                        if isinstance(server_cfg, dict)
                        else (runtime is not None)
                    ),
                    "connected": runtime is not None,
                    "transport": self._safe_mcp_transport(server_cfg),
                    "tools_count": len(server_tools),
                    "tools": server_tools,
                }
            )
        return result

    async def _invoke_astrbot_tool(
        self, tool: Any, arguments: dict[str, Any], event: Any = None
    ) -> str:
        """直接调用 AstrBot 内部注册的 FunctionTool，不经过 AstrBot 主模型。"""
        event = event if event is not None else self.event_for("")
        handler = getattr(tool, "handler", None)

        if callable(handler):
            ready = handler(event, **arguments)
        else:
            run_ctx: Any = None
            if ContextWrapper is not None:
                inner_ctx: Any = None
                if AstrAgentContext is not None:
                    try:
                        inner_ctx = AstrAgentContext(context=self.context, event=event)
                    except Exception:  # noqa: BLE001
                        inner_ctx = None
                if inner_ctx is None:
                    inner_ctx = type(
                        "_CompatAgentContext",
                        (),
                        {"context": self.context, "event": event},
                    )()
                try:
                    run_ctx = ContextWrapper(context=inner_ctx)
                except Exception:  # noqa: BLE001
                    run_ctx = None
            if run_ctx is None:
                run_ctx = type(
                    "_CompatRunContext",
                    (),
                    {
                        "context": type(
                            "_CompatAgentContext",
                            (),
                            {"context": self.context, "event": event},
                        )(),
                        "tool_call_timeout": 120,
                    },
                )()
            ready = tool.call(run_ctx, **arguments)

        outputs: list[str] = []
        if inspect.isasyncgen(ready):
            async for item in ready:
                if item is not None:
                    text = _extract_tool_output(item)
                    if text:
                        outputs.append(text)
            if not outputs:
                event_result = getattr(event, "get_result", lambda: None)()
                text = _extract_tool_output(event_result)
                if text:
                    outputs.append(text)
        elif inspect.isawaitable(ready):
            returned = await ready
            text = _extract_tool_output(returned)
            if text:
                outputs.append(text)
            elif getattr(event, "get_result", None):
                fallback = _extract_tool_output(event.get_result())
                if fallback:
                    outputs.append(fallback)
        elif ready is not None:
            text = _extract_tool_output(ready)
            if text:
                outputs.append(text)

        return "\n".join(outputs).strip() or "（工具执行完成，无文字输出）"

    # ------------------------------------------------------------------
    # 后台任务执行
    # ------------------------------------------------------------------
    async def _run_agent_task(
        self,
        agent: dict[str, Any],
        text: str,
        umo: str,
        sender_id: str = "",
        *,
        kind: str = "ask",
        delivery_mode: str = "direct",
    ) -> TaskRecord | None:
        """投递并交给后台观察者，返回任务记录（投递失败返回 None）。"""
        try:
            record, reused = await self.tasks.submit(
                agent,
                text,
                umo,
                sender_id=sender_id,
                kind=kind,
                delivery_mode=delivery_mode,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 投递给 %s 失败：%s", agent.get("name"), exc)
            await self._push_text(umo, f"【{agent.get('name')}】投递失败：{exc}")
            return None
        if not reused:
            self._spawn_watch(record)
        return record

    def _record_line(self, record: TaskRecord) -> str:
        ages = max(0, int(time.time() - record.created_at))
        if ages < 60:
            when = f"{ages} 秒前"
        elif ages < 3600:
            when = f"{ages // 60} 分钟前"
        else:
            when = f"{ages // 3600} 小时前"
        state = {
            "queued": "排队",
            "running": "进行中",
            "waiting": "后台等待",
            "completed": "完成",
            "failed": "失败",
            "cancelled": "已停止",
        }.get(record.status, record.status)
        line = (
            f"#{record.short_id} {state} · {record.agent_name} · {when} · "
            f"{record.task_preview or '（无摘要）'}"
        )
        progress = str(getattr(record, "progress", "") or "")
        if progress:
            line += f" · 进度：{progress[:40]}"
        return line

    # ------------------------------------------------------------------
    # 子代理模式（llm_tool）
    # ------------------------------------------------------------------
    @filter.llm_tool(name="openbot_list_agents")
    async def tool_openbot_list_agents(self, event: AstrMessageEvent) -> str:
        """查看本机 OpenBot 当前在线、可派发任务的子代理列表与分工建议。

        当你需要把任务委派给本机 OpenBot（如操控本地电脑、读写本地代码/文件、
        执行终端命令、浏览器自动化或协作开发），但不确定有哪些可用子代理时，先调用本工具。
        """
        self._record_event(event)
        if not as_bool(self._cfg("subagent", "enable_subagent_tools", True), True):
            return "OpenBot 子代理工具已在插件配置中关闭。"
        if not self._is_authorized(event):
            return "当前用户没有调用本机 OpenBot 子代理的权限。"
        if as_bool(self._cfg("callback", "enable_tool_callback", True), True) and not self.callback.running:
            await self._ensure_callback_server()
        try:
            agents = await self._list_agents()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 子代理列举失败：%s", exc)
            return f"连不上本机 OpenBot：{exc}"
        if not agents:
            return (
                "本机 OpenBot 已连通，但还没有智能体开启 Local scripts。"
                "请先在 OpenBot 中打开对应助手的 Permissions > Local scripts。"
            )
        default = str(self._cfg("bridge_general", "target_agent", "") or "").strip()
        lines = [f"当前可派发的 OpenBot 子代理（近 1 小时共投递 {self.tasks.hour_deliveries()} 次）："]
        default_found = False
        for item in agents:
            name = str(item.get("name") or item.get("id"))
            agent_id = str(item.get("id") or "")
            is_default = bool(
                default
                and (
                    name.lower() == default.lower()
                    or agent_id.lower() == default.lower()
                )
            )
            if is_default:
                default_found = True
            inflight = self.tasks.inflight(agent_id)
            bits = []
            if is_default:
                bits.append("默认主代理")
            if inflight:
                bits.append(f"在跑 {inflight}")
            suffix = f"（{'，'.join(bits)}）" if bits else ""
            lines.append(f"- {name}{suffix}")
        if default and not default_found:
            lines.append(
                f"注意：配置的默认目标「{default}」尚未开启 Local scripts，"
                "调用时请显式传 agent 参数或先为其开启。"
            )
        hint = str(self._cfg("subagent", "routing_hint", "") or "").strip()
        if hint:
            lines.append(f"分工提示：{hint}")
        return "\n".join(lines)

    def _delivery_mode_arg(self, raw: str) -> tuple[str, str]:
        """解析工具传入的 delivery_mode；留空时用配置的默认值。"""
        text = str(raw or "").strip().lower()
        if text and text not in VALID_DELIVERY_MODES:
            return "", (
                "delivery_mode 只能是 relay / direct / silent："
                "relay=让宿主主代理用自己的口吻转述，direct=直接发原文，"
                "silent=只记对话不出声。"
            )
        return (text or default_delivery_mode(self._cfg)), ""

    @filter.llm_tool(name="openbot_delegate")
    async def tool_openbot_delegate(
        self,
        event: AstrMessageEvent,
        task: str,
        agent: str = "",
        delivery_mode: str = "",
    ) -> str:
        """同步派发任务给本机 OpenBot 子代理并等待结果返回给主模型汇总。

        适合需要本机操控电脑、查本地文件、查资料、跑简短脚本或写小段代码的任务。
        如果子代理耗时超过同步等待上限，会自动无缝转入后台继续跑并在完成后直接把结果发回当前会话，不会丢任务。

        Args:
            task(string): 完整独立的任务说明，写清楚目标、必要上下文和期望输出（子代理看不到你当前聊天记录）
            agent(string): 可选，指定子代理名字（如 AgentA / AgentB / Kimi / AgentC）；留空用配置里的默认主代理
            delivery_mode(string): 可选，仅当任务转入后台发送结果时生效；relay=由你用自己的口吻转述（默认）、direct=直接发原文、silent=只写对话不出声
        """
        if not as_bool(self._cfg("subagent", "enable_subagent_tools", True), True):
            return "OpenBot 子代理工具已在插件配置中关闭。"
        if not self._is_authorized(event):
            return "当前用户没有调用本机 OpenBot 子代理的权限。"
        mode, mode_err = self._delivery_mode_arg(delivery_mode)
        if mode_err:
            return mode_err
        self._record_event(event)
        task_text = (task or "").strip()
        if not task_text:
            return "任务描述不能为空，请写清要让 OpenBot 子代理做什么。"

        if as_bool(self._cfg("callback", "enable_tool_callback", True), True) and not self.callback.running:
            await self._ensure_callback_server()
        try:
            agents = await self._list_agents()
        except Exception as exc:  # noqa: BLE001
            return f"连不上本机 OpenBot：{exc}"
        if not agents:
            return "本机 OpenBot 暂无开启 Local scripts 的子代理。"

        targets, err = self._pick_agents(agents, agent)
        if not targets:
            return err
        if len(targets) > 1:
            return (
                "同步子代理调用一次只支持派给一个助手；"
                "如需同时派给多个助手，请改用 openbot_delegate_async。"
            )

        target = targets[0]
        name = str(target.get("name") or target.get("id"))
        umo = event.unified_msg_origin
        sender_id = str(event.get_sender_id() or "")
        payload_text = await self._inbound_payload(event, task_text)
        try:
            record, reused = await self.tasks.submit(
                target,
                payload_text,
                umo,
                sender_id=sender_id,
                delivery_mode=mode,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 子代理投递给 %s 失败：%s", name, exc)
            return f"派发给【{name}】失败：{exc}"
        if reused:
            return (
                f"这条任务刚刚已经派给【{name}】过（任务 #{record.short_id}），"
                "结果出来后会自动发回，无需重复派发。"
            )

        total_timeout = as_float(self._cfg("openbot", "timeout_seconds", 600), 600.0)
        sync_timeout = as_float(self._cfg("subagent", "sync_timeout_seconds", 90), 90.0)
        hard_cap = clamp_sync_hard_cap(
            self._cfg("subagent", "sync_hard_cap_seconds", 100), 100.0
        )
        # AstrBot 底层对单次 llm_tool 执行默认有 120 秒硬超时，同步等待必须留出余量
        effective_sync = min(sync_timeout, total_timeout, hard_cap)

        try:
            answer = await self.tasks.await_result(record, timeout=effective_sync)
            return f"【{name}】返回结果：\n{answer or '（没有文字回答）'}"
        except TimeoutError:
            self._spawn_watch(record)
            return (
                f"已派发给 OpenBot 子代理【{name}】（任务 #{record.short_id}），"
                f"因任务耗时超过 {int(effective_sync)} 秒，已自动转入后台继续等待；"
                "完成后会自动把完整结果发回当前会话。"
                "请先简要告知用户任务仍在后台执行，不要重复派发同一任务。"
            )
        except asyncio.CancelledError:
            # 被 AstrBot 框架超时取消时，把已投递任务接力到后台，避免白跑丢结果
            logger.warning(
                "[openbot-bridge] 同步等待【%s】被框架取消，已转入后台继续等待并回发结果",
                name,
            )
            self._spawn_watch(record)
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 等待子代理 %s 失败：%s", name, exc)
            return f"【{name}】执行失败：{exc}（任务 #{record.short_id}）"

    @filter.llm_tool(name="openbot_delegate_async")
    async def tool_openbot_delegate_async(
        self,
        event: AstrMessageEvent,
        task: str,
        agent: str = "",
        delivery_mode: str = "",
        batch_id: str = "",
        batch_size: int = 1,
        urgent: bool = False,
    ) -> str:
        """异步在后台派发长任务给本机 OpenBot 子代理，不阻塞当前对话。

        适合预计耗时较长的任务（如多文件改代码、跑测试、构建打包、长程调研），
        或需要传 agent="all" 同时派给多个子代理并行处理的场景。完成后会自动把结果推送回当前会话。

        Args:
            task(string): 完整独立的任务说明，写清楚目标、必要上下文和期望输出
            agent(string): 可选，指定子代理名字（如 AgentA / AgentB / Kimi / AgentC），传 all 表示同时派给全部可用子代理；留空用默认主代理
            delivery_mode(string): 可选，结果怎么回到用户眼前；relay=由你用自己的口吻转述（默认）、direct=直接发原文、silent=只写对话不出声
            batch_id(string): 可选，同一批任务的共享批次号；留空且同时派给多个助手时自动生成（relay 模式下会合并成一份汇总转述）
            batch_size(int): 可选，这批一共几个任务；留 1 表示按实际派发数算
            urgent(bool): 可选，紧急任务在夜间免打扰时段也照常提醒用户
        """
        if not as_bool(self._cfg("subagent", "enable_subagent_tools", True), True):
            return "OpenBot 子代理工具已在插件配置中关闭。"
        if not self._is_authorized(event):
            return "当前用户没有调用本机 OpenBot 子代理的权限。"
        mode, mode_err = self._delivery_mode_arg(delivery_mode)
        if mode_err:
            return mode_err
        self._record_event(event)
        task_text = (task or "").strip()
        if not task_text:
            return "任务描述不能为空，请写清要让 OpenBot 子代理做什么。"

        if as_bool(self._cfg("callback", "enable_tool_callback", True), True) and not self.callback.running:
            await self._ensure_callback_server()
        try:
            agents = await self._list_agents()
        except Exception as exc:  # noqa: BLE001
            return f"连不上本机 OpenBot：{exc}"
        if not agents:
            return "本机 OpenBot 暂无开启 Local scripts 的子代理。"

        targets, err = self._pick_agents(agents, agent)
        if not targets:
            return err
        truncated = 0
        if (agent or "").strip().lower() == "all":
            limit = as_int(self._cfg("bridge_general", "max_all_targets", 3), 3)
            if limit > 0 and len(targets) > limit:
                truncated = len(targets) - limit
                targets = targets[:limit]

        umo = event.unified_msg_origin
        sender_id = str(event.get_sender_id() or "")
        sent: list[TaskRecord] = []
        errors: list[str] = []
        payload_text = await self._inbound_payload(event, task_text)
        effective_batch_id = str(batch_id or "").strip()
        try:
            effective_size = max(1, as_int(batch_size, 1))
        except (TypeError, ValueError):
            effective_size = 1
        if not effective_batch_id and mode == "relay" and len(targets) > 1:
            # 同时派给多个助手且走 relay：自动生成共享批次，合并成一份汇总转述
            effective_batch_id = f"batch-{short_id(6)}"
            effective_size = len(targets)
        elif effective_batch_id and effective_size <= 1 and len(targets) > 1:
            effective_size = len(targets)

        for target in targets:
            try:
                record, reused = await self.tasks.submit(
                    target,
                    payload_text,
                    umo,
                    sender_id=sender_id,
                    delivery_mode=mode,
                    batch_id=effective_batch_id,
                    batch_size=effective_size,
                    urgent=as_bool(urgent, False),
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(f"【{target.get('name')}】投递失败：{exc}")
                continue
            if not reused:
                # 每条任务各自一个观察者，谁先答完谁先推回会话
                self._spawn_watch(record)
            sent.append(record)

        if not sent:
            return "\n".join(errors) or "没有成功投递任何任务。"

        names = "、".join(f"{record.agent_name}（#{record.short_id}）" for record in sent)
        message = f"已在后台派发给 OpenBot 子代理：{names}，完成后会分别把结果推送到当前会话。"
        if truncated:
            message += f"\n（按配置 max_all_targets 只派发了前 {len(targets)} 个，另有 {truncated} 个未派发）"
        if errors:
            message += "\n" + "\n".join(errors)
        return message

    def _task_status_text(self, record: TaskRecord) -> str:
        elapsed = max(0, int(time.time() - record.created_at))
        state = {
            "queued": "排队",
            "running": "进行中",
            "waiting": "后台等待",
            "completed": "完成",
            "failed": "失败",
            "cancelled": "已停止",
        }.get(record.status, record.status)
        lines = [
            f"任务 #{record.short_id} · {record.agent_name} · {state} · 已耗时 {elapsed} 秒",
            f"· 内容：{record.task_preview or '（无摘要）'}",
        ]
        progress = str(getattr(record, "progress", "") or "")
        if progress:
            stamp = float(getattr(record, "progress_updated_at", 0.0) or record.updated_at)
            ago = max(0, int(time.time() - stamp))
            lines.append(f"· 当前进度：{progress}（{ago} 秒前更新）")
        else:
            lines.append("· 当前进度：子代理还没有上报进度")
        history = list(getattr(record, "progress_history", []) or [])
        if history:
            lines.append("· 最近节点：" + " → ".join(history[-3:]))
        if record.error:
            lines.append(f"· 错误：{record.error}")
        if record.answer_preview:
            lines.append(f"· 回答：{record.answer_preview}")
        return "\n".join(lines)

    @filter.llm_tool(name="openbot_task_status")
    async def tool_openbot_task_status(
        self, event: AstrMessageEvent, task_token: str = ""
    ) -> str:
        """查询 OpenBot 后台任务的实时进度与已耗时。

        用户问「那个任务跑到哪一步了 / 还要多久」时调用；留空则查本会话最近一个任务。

        Args:
            task_token(string): 可选，任务短号（如 a1b2）或投递号前缀；留空查本会话最近任务
        """
        self._record_event(event)
        if not as_bool(self._cfg("subagent", "enable_subagent_tools", True), True):
            return "OpenBot 子代理工具已在插件配置中关闭。"
        if not self._is_authorized(event):
            return "当前用户没有查询本机 OpenBot 任务的权限。"
        umo = event.unified_msg_origin
        token = str(task_token or "").strip()
        record = (
            self.tasks.find_by_token(umo, token) if token else self.tasks.last_for(umo)
        )
        if record is None:
            return "本会话没有找到对应任务。" if token else "本会话还没有任务记录。"
        return self._task_status_text(record)

    # ------------------------------------------------------------------
    # 命令入口
    # ------------------------------------------------------------------
    @filter.command(
        "ask",
        alias={"问OpenBot", "问助手"},
        desc=(
            "把问题交给本机 OpenBot 智能体：/ask <问题>，/ask @名字 <问题>，"
            "/ask all <问题>，/ask tasks|last|cancel|diag|status|umo"
        ),
    )
    async def cmd_ask(self, event: AstrMessageEvent, args: GreedyStr):
        event.stop_event()
        if not self._is_authorized(event):
            await event.send(
                event.plain_result("没有权限使用这个命令。需要管理员身份或加入白名单。")
            )
            return
        self._record_event(event)

        raw = str(args or "").strip()
        if not raw:
            await event.send(event.plain_result(USAGE_TEXT))
            return

        umo = event.unified_msg_origin
        parts = raw.split(None, 1)
        head = parts[0].lower()
        rest = parts[1].strip() if len(parts) > 1 else ""

        if head in ("status", "状态"):
            await event.send(event.plain_result(await self._status_text()))
            return

        if head in ("umo", "会话", "id"):
            await event.send(event.plain_result("当前会话 UMO：" + umo))
            return

        if head in ("tasks", "任务", "ls"):
            await event.send(event.plain_result(self._tasks_text(umo)))
            return

        if head in ("last", "最近", "上次"):
            await event.send(event.plain_result(self._last_task_text(umo)))
            return

        if head in ("cancel", "stop", "停止"):
            cancelled = await self.tasks.cancel(umo, rest or "all")
            if not cancelled:
                await event.send(
                    event.plain_result(
                        "没有找到可停止的任务。"
                        if not rest
                        else f"没有可停止的任务 #{rest.lstrip('#')}（可能已结束，或短号对应多条任务）。"
                    )
                )
            else:
                lines = [f"已停止 {len(cancelled)} 个任务："]
                lines.extend(self._record_line(record) for record in cancelled)
                await event.send(event.plain_result("\n".join(lines)))
            return

        if head in ("diag", "诊断"):
            await event.send(event.plain_result(await self._diag_text(umo)))
            return

        hint = ""
        text = raw
        if head == "all":
            hint = "all"
            text = rest
        elif raw.startswith("@"):
            tokens = raw[1:].split(None, 1)
            hint = tokens[0] if tokens else ""
            text = tokens[1].strip() if len(tokens) > 1 else ""

        # v1.7.0：媒体 / 引用 / 历史统一交给 inbound；关掉媒体开关时退回 v1.6.0 行为
        media = "" if self.inbound.media_enabled() else await self._extra_media_text(event)
        payload_text = await self._inbound_payload(
            event, self._decorate_inbound(event, text, media)
        )
        if not payload_text.strip():
            await event.send(event.plain_result("问题内容和附件都是空的，没法转发。"))
            return

        if as_bool(self._cfg("callback", "enable_tool_callback", True), True) and not self.callback.running:
            await self._ensure_callback_server()
        try:
            agents = await self._list_agents()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 列出智能体失败：%s", exc)
            await event.send(event.plain_result(f"连不上 OpenBot：{exc}"))
            return

        if not agents:
            await event.send(
                event.plain_result(
                    "OpenBot 侧还没有开启 Local scripts 的智能体。"
                    "请在 OpenBot 中打开目标智能体的 Settings > Permissions > Local scripts。"
                )
            )
            return

        truncated = 0
        if hint.lower() == "all":
            try:
                is_admin = bool(event.is_admin())
            except Exception:  # noqa: BLE001
                is_admin = False
            if not is_admin:
                await event.send(
                    event.plain_result("只有管理员可以用 /ask all 群发任务。")
                )
                return
            limit = as_int(self._cfg("bridge_general", "max_all_targets", 3), 3)
            targets = list(agents)
            if limit > 0 and len(targets) > limit:
                truncated = len(targets) - limit
                targets = targets[:limit]
        else:
            targets, err = self._pick_agents(agents, hint)
            if not targets:
                await event.send(event.plain_result(err))
                return

        sender_id = str(event.get_sender_id() or "")
        records: list[TaskRecord] = []
        errors: list[str] = []
        for target in targets:
            try:
                record, reused = await self.tasks.submit(
                    target, payload_text, umo, sender_id=sender_id
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(f"【{target.get('name')}】{exc}")
                continue
            records.append(record)
            if reused:
                errors.append(f"【{record.agent_name}】同上一条重复，已合并到 #{record.short_id}")
            else:
                self._spawn_watch(record)

        if not records:
            await event.send(event.plain_result("转交失败：\n" + "\n".join(errors)))
            return

        lines = [
            "已转给 "
            + "、".join(f"{record.agent_name}（#{record.short_id}）" for record in records)
            + "，等待回答……",
            "· 看进度：/ask tasks　· 停止：/ask cancel",
        ]
        if truncated:
            lines.append(f"（按配置只发了前 {len(records)} 个助手，另有 {truncated} 个未发送）")
        if errors:
            lines.extend(errors)
        await event.send(event.plain_result("\n".join(lines)))

    @filter.event_message_type(filter.EventMessageType.ALL, priority=-100)
    async def on_any_message(self, event: AstrMessageEvent):
        """可选：把指定会话的所有消息都转给 OpenBot，不再由 AstrBot 自己的模型回答。"""
        if not as_bool(self._cfg("bridge_general", "forward_all", False), False):
            return
        umos = self._cfg("bridge_general", "forward_umos", []) or []
        if not umos or event.unified_msg_origin not in umos:
            return
        if not self._is_authorized(event):
            return
        if (
            as_bool(self._cfg("bridge_general", "forward_group_require_at", True), True)
            and not self._is_addressed(event)
        ):
            return
        text = event.get_message_str().strip()
        if text.startswith("/"):
            # 其他（或拼错的）指令不要误转发给 OpenBot
            return
        media = await self._extra_media_text(event)
        if not text and not media:
            return
        event.stop_event()
        self._record_event(event)
        umo = event.unified_msg_origin
        payload_text = self._decorate_inbound(event, text, media)

        async def _job() -> None:
            try:
                agents = await self._list_agents()
                targets, err = self._pick_agents(agents, "")
                if not targets:
                    await self._push_text(umo, err or "OpenBot 侧没有可用智能体。")
                    return
                await self._run_agent_task(
                    targets[0],
                    payload_text,
                    umo,
                    str(event.get_sender_id() or ""),
                    kind="forward",
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("[openbot-bridge] 后台任务异常：%s", exc)
                await self._push_text(umo, f"转交 OpenBot 失败：{exc}")

        self._spawn(_job())

    # ------------------------------------------------------------------
    # 文本视图
    # ------------------------------------------------------------------
    def _tasks_text(self, umo: str) -> str:
        records = self.tasks.recent_records(8, umo=umo)
        if not records:
            return "本会话还没有任务记录。"
        active = self.tasks.active_records(umo)
        lines = [f"本会话任务（进行中 {len(active)} 个，近 1 小时全站投递 {self.tasks.hour_deliveries()} 次）："]
        lines.extend(self._record_line(record) for record in records)
        return "\n".join(lines)

    def _last_task_text(self, umo: str) -> str:
        record = self.tasks.last_for(umo)
        if record is None:
            return "本会话还没有任务记录。"
        lines = [
            f"最近一次任务 #{record.short_id}",
            f"· 助手：{record.agent_name}",
            f"· 状态：{record.status}",
            f"· 已耗时：{max(0, int(time.time() - record.created_at))} 秒",
            f"· 内容：{record.task_preview or '（无摘要）'}",
        ]
        if record.delivery_id:
            lines.append(f"· 投递号：{record.delivery_id[:8]}")
        if record.answer_preview:
            lines.append(f"· 回答：{record.answer_preview}")
        if getattr(record, "progress", ""):
            lines.append(f"· 进度：{record.progress}")
        history = list(getattr(record, "progress_history", []) or [])
        if history:
            lines.append("· 进度节点：" + " → ".join(history[-3:]))
        if record.error:
            lines.append(f"· 错误：{record.error}")
        return "\n".join(lines)

    async def _diag_text(self, umo: str) -> str:
        info = self.client.connection_info()
        counts = self.tasks.counts()
        base_url = str(info.get("base_url") or "").strip()
        if base_url:
            url_label = base_url
        elif info.get("url_file_exists") is True:
            url_label = "待首次请求加载（url 文件已就绪）"
        elif "url_file_exists" not in info:
            url_label = "待首次请求加载"
        else:
            url_label = "（未找到 url 文件，请确认 OpenBot 已启动）"

        if info.get("token_loaded"):
            token_label = "已加载"
        elif info.get("token_file_exists") is True:
            token_label = "待首次请求加载（令牌文件已就绪）"
        elif "token_file_exists" not in info:
            token_label = "待首次请求加载"
        else:
            token_label = "未找到令牌文件"

        lines = [
            f"OpenBot Bridge {VERSION} 诊断",
            f"· 接口地址：{url_label}",
            f"· 令牌：{token_label}",
            f"· 数据目录：{plugin_data_dir()}",
            f"· 任务：进行中 {sum(counts.get(k, 0) for k in ('queued', 'running', 'waiting'))}，"
            f"完成 {counts.get('completed', 0)}，失败 {counts.get('failed', 0)}，"
            f"已停止 {counts.get('cancelled', 0)}",
            f"· 近 1 小时投递：{self.tasks.hour_deliveries()} 次",
            f"· 回调服务：{'运行中 ' + self.callback.url if self.callback.running else '未启动'}",
            f"· 管理类回调：{'允许' if self.callback.management_allowed() else '已禁止'}",
            f"· 上下文同步：{'开启' if as_bool(self._cfg('bridge_general', 'sync_push_to_context', True), True) else '关闭'}"
            f"（上限 {clamp_sync_context_chars(self._cfg('bridge_general', 'sync_context_max_chars', 2000))} 字）",
            f"· 入站上下文：引用{'开' if self.inbound.reference_enabled() else '关'}"
            f" / 媒体{'开' if self.inbound.media_enabled() else '关'}"
            f" / 历史{'开' if self.inbound.history_enabled() else '关'}"
            f"（最近 {as_int(self._cfg('inbound', 'max_history_messages', 5), 5)} 条 / "
            f"{as_int(self._cfg('inbound', 'max_history_chars', 800), 800)} 字）",
            f"· 进度心跳：{'开启' if as_bool(self._cfg('progress', 'enable_progress', True), True) else '关闭'}"
            f"（QQ 提醒{'开' if as_bool(self._cfg('progress', 'progress_notify_enabled', False), False) else '关'}"
            f"，最小间隔 {as_int(self._cfg('progress', 'progress_notify_min_interval', 60), 60)} 秒）",
            f"· 批次汇聚：窗口 {int(self.batcher.window_seconds())} 秒；免打扰："
            + (
                f"开启 {self._cfg('batcher', 'quiet_hours_range', '23:30-08:00')}"
                f"（当前{'命中' if quiet_degraded(self._cfg) else '未命中'}）"
                if as_bool(self._cfg("batcher", "quiet_hours_enabled", False), False)
                else "关闭"
            ),
            f"· 回传方式：异步默认 {default_delivery_mode(self._cfg)}"
            f"（relay 失败{'改直发' if self.relay.fallback_enabled() else '不回退'}，"
            f"上限 {clamp_relay_max_chars(self._cfg('subagent', 'relay_max_chars', 4000))} 字 / "
            f"{int(clamp_relay_timeout(self._cfg('subagent', 'relay_timeout_seconds', 120)))} 秒"
            f"，私信唤醒：{'可用' if self.relay.available() else '宿主版本不支持，自动直发'}）",
            f"· 最后错误：{self.tasks.last_error or self.client.last_error or '无'}",
            f"· 运行时长：{uptime_text(time.time() - self._boot_at)}",
        ]
        audits = recent_audit(5)
        if audits:
            lines.append("最近审计：")
            for item in audits:
                lines.append(
                    "· {} {} {} {}".format(
                        str(item.get("ts") or "")[11:19],
                        item.get("action") or "",
                        item.get("target") or "",
                        item.get("status") or "",
                    ).rstrip()
                )
        return "\n".join(lines)

    async def _status_text(self) -> str:
        if as_bool(self._cfg("callback", "enable_tool_callback", True), True) and not self.callback.running:
            await self._ensure_callback_server()
        try:
            agents = await self._list_agents()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 状态查询失败：%s", exc)
            return f"OpenBot 连接失败：{exc}"
        if not agents:
            return (
                "OpenBot 已连通，但没有任何智能体开启 Local scripts。"
                "请在 OpenBot 里打开 Settings > Permissions > Local scripts。"
            )
        lines = [f"OpenBot 已连通（Bridge {VERSION}）。当前可用的智能体："]
        for agent in agents:
            agent_id = str(agent.get("id") or "")
            inflight = self.tasks.inflight(agent_id)
            suffix = f"（在跑 {inflight}）" if inflight else ""
            lines.append(f"- {agent.get('name')}（{agent_id}）{suffix}")
        default = str(self._cfg("bridge_general", "target_agent", "") or "").strip()
        if default:
            found = any(
                str(agent.get("name", "")).lower() == default.lower()
                or str(agent.get("id", "")).lower() == default.lower()
                for agent in agents
            )
            lines.append("默认目标：" + default + ("" if found else "（未开启 Local scripts！）"))
        else:
            lines.append("默认目标：未设置（按 @名字 选择；只有一个可用助手时自动选它）")
        subagent_on = as_bool(self._cfg("subagent", "enable_subagent_tools", True), True)
        lines.append("子代理工具：" + ("已开启" if subagent_on else "已关闭"))
        if self.callback.running:
            all_tools = self._get_exposed_tools("all")
            mcp_count = sum(1 for tool in all_tools if self._is_mcp_tool(tool))
            plugin_count = len(all_tools) - mcp_count
            sm = self._get_skill_manager()
            skills_count = (
                len(sm.list_skills(active_only=False, runtime="local", include_same_names=False))
                if sm is not None
                else 0
            )
            lines.append(
                f"反向工具回调：已运行（{self.callback.url}，"
                f"管理操作{'允许' if self.callback.management_allowed() else '已禁止'}，"
                f"{plugin_count} 个插件工具 / {mcp_count} 个 MCP 工具 / {skills_count} 个技能）"
            )
        else:
            lines.append(
                "反向工具回调："
                + (
                    "未启动"
                    if as_bool(self._cfg("callback", "enable_tool_callback", True), True)
                    else "已关闭"
                )
            )
        only_admin = as_bool(self._cfg("bridge_general", "only_admin", True), True)
        lines.append("权限：" + ("仅管理员" if only_admin else "非管理员也可用"))
        lines.append(f"在途任务：{len(self.tasks.active_records())} 个 · 近 1 小时投递 {self.tasks.hour_deliveries()} 次")
        return "\n".join(lines)

    # ------------------------------------------------------------------
    # WebUI 独立可视化管理面板（v1.8.0）
    # ------------------------------------------------------------------
    def _register_web_apis(self) -> None:
        register_api = getattr(self.context, "register_web_api", None)
        if not callable(register_api):
            return
        routes = [
            (
                f"/{PLUGIN_NAME}/overview",
                self._web_api_overview,
                ["GET"],
                "获取 OpenBot 桥接助手、会话与任务概览",
            ),
            (
                f"/{PLUGIN_NAME}/rescan",
                self._web_api_rescan,
                ["POST"],
                "强制刷新本机 OpenBot 助手与会话列表",
            ),
            (
                f"/{PLUGIN_NAME}/save_selection",
                self._web_api_save_selection,
                ["POST"],
                "保存默认目标助手、白名单与全量转发会话",
            ),
            (
                f"/{PLUGIN_NAME}/save_settings",
                self._web_api_save_settings,
                ["POST"],
                "保存回传方式、免打扰、进度心跳与限流策略",
            ),
            (
                f"/{PLUGIN_NAME}/probe_agent",
                self._web_api_probe_agent,
                ["POST"],
                "探测指定 OpenBot 助手连通性与待办状态",
            ),
            (
                f"/{PLUGIN_NAME}/cancel_task",
                self._web_api_cancel_task,
                ["POST"],
                "取消指定在途任务",
            ),
        ]
        for route, handler, methods, desc in routes:
            try:
                register_api(route, handler, methods, desc)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[openbot-bridge] 注册 WebUI 接口 %s 失败：%s", route, exc)

    @staticmethod
    async def _read_web_json() -> dict[str, Any]:
        import inspect

        for mod_path, attr in (
            ("astrbot.dashboard.plugin_request", "request"),
            ("quart", "request"),
        ):
            try:
                mod = __import__(mod_path, fromlist=[attr])
                req = getattr(mod, attr, None)
                if req is None:
                    continue
                get_json = getattr(req, "get_json", None) or getattr(req, "json", None)
                if callable(get_json):
                    try:
                        data = get_json(silent=True)
                    except TypeError:
                        data = get_json()
                    if inspect.isawaitable(data):
                        data = await data
                    if isinstance(data, dict):
                        return data
            except Exception:  # noqa: BLE001
                continue
        return {}

    async def _web_api_overview(self) -> dict[str, Any]:
        try:
            data = await self.dashboard.build_overview(force_refresh_agents=False)
            return {"status": "ok", "data": data}
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "message": f"加载桥接概览失败：{exc}"}

    async def _web_api_rescan(self) -> dict[str, Any]:
        try:
            data = await self.dashboard.build_overview(force_refresh_agents=True)
            return {"status": "ok", "data": data}
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "message": f"重新检测失败：{exc}"}

    async def _web_api_save_selection(self) -> dict[str, Any]:
        try:
            body = await self._read_web_json()
            data = await self.dashboard.apply_selection_update(body)
            return {"status": "ok", "data": data}
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "message": f"保存助手与会话选择失败：{exc}"}

    async def _web_api_save_settings(self) -> dict[str, Any]:
        try:
            body = await self._read_web_json()
            data = await self.dashboard.apply_settings_update(body)
            return {"status": "ok", "data": data}
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "message": f"保存桥接策略失败：{exc}"}

    async def _web_api_probe_agent(self) -> dict[str, Any]:
        try:
            body = await self._read_web_json()
            agent_id = str(body.get("agent_id") or "").strip()
            data = await self.dashboard.probe_agent(agent_id)
            return {"status": "ok", "data": data}
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "message": f"探测助手失败：{exc}"}

    async def _web_api_cancel_task(self) -> dict[str, Any]:
        try:
            body = await self._read_web_json()
            task_id = str(body.get("task_id") or "").strip()
            data = await self.dashboard.cancel_task(task_id)
            return {"status": "ok", "data": data}
        except Exception as exc:  # noqa: BLE001
            return {"status": "error", "message": f"取消任务失败：{exc}"}

    async def terminate(self) -> None:
        try:
            await self.tasks.shutdown()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 关闭后台任务失败：%s", exc)
        try:
            await self.callback.cleanup()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 关闭反向工具回调失败：%s", exc)
        try:
            await self.client.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 关闭 HTTP 会话失败：%s", exc)
        parent = getattr(super(), "terminate", None)
        if parent is not None:
            await parent()
