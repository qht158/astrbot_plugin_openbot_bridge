"""OpenBot Bridge 独立可视化管理面板后端逻辑（v1.8.0）。

负责：
* 实时拉取本机 OpenBot 可用助手列表、在途任务数与投递统计；
* 只读扫描 AstrBot 会话数据库，按适配器与群聊/频道/私聊分类列出所有已接入会话，
  并自动合并配置里已有的白名单与全量转发 UMO；
* 统一组装面板概览 JSON、校验并持久化配置变更、探测助手连通性、取消在途任务。
"""

from __future__ import annotations

import asyncio
import os
import re
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from astrbot.api import logger

from .client import pending_summary
from .relay import default_delivery_mode
from .utils import (
    VALID_DELIVERY_MODES,
    VERSION,
    _astrbot_data_root,
    as_bool,
    as_int,
    clamp_int,
    clamp_relay_max_chars,
    clamp_relay_timeout,
    clamp_sync_context_chars,
    normalize_delivery_mode,
    uptime_text,
)

_SPLIT_RE = re.compile(r"[,、，;；\n\r]+")


def parse_str_list(raw: Any) -> list[str]:
    """把逗号/换行字符串或列表规整为去重保序的非空字符串列表。"""
    if raw is None:
        return []
    if isinstance(raw, str):
        items = _SPLIT_RE.split(raw)
    elif isinstance(raw, (list, tuple, set)):
        items = [str(x) for x in raw]
    else:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        text = str(item or "").strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    return out


def parse_umo_meta(umo: str, platform_id: str = "") -> dict[str, str]:
    """解析 UMO（adapter:message_type:target_id）为结构化展示字段。"""
    text = str(umo or "").strip()
    parts = text.split(":")
    adapter = str(platform_id or "").strip()
    if not adapter:
        adapter = parts[0].strip() if len(parts) >= 1 and parts[0].strip() else "unknown"

    msg_type_raw = parts[1].strip() if len(parts) >= 2 else ""
    msg_lower = msg_type_raw.lower()
    if "channel" in msg_lower or "guild" in msg_lower or "forum" in msg_lower:
        chat_type = "channel"
        chat_label = "频道"
    elif "group" in msg_lower or "room" in msg_lower or "chatroom" in msg_lower:
        chat_type = "group"
        chat_label = "群聊"
    elif "friend" in msg_lower or "private" in msg_lower or "direct" in msg_lower:
        chat_type = "private"
        chat_label = "私聊"
    else:
        chat_type = "other"
        chat_label = msg_type_raw or "会话"

    if len(parts) >= 3:
        target_id = ":".join(parts[2:]).strip() or text
    else:
        target_id = text

    return {
        "umo": text,
        "adapter": adapter,
        "message_type": msg_type_raw,
        "chat_type": chat_type,
        "chat_label": chat_label,
        "target_id": target_id,
    }


def resolve_astrbot_db_path(conversation_manager: Any) -> str:
    """优先从 conversation_manager.db 解析 SQLite 路径，回退到 data_v4.db。"""
    db_obj = getattr(conversation_manager, "db", None)
    candidates: list[Any] = []
    if db_obj is not None:
        candidates.extend(
            [
                getattr(db_obj, "db_path", None),
                getattr(db_obj, "database", None),
                getattr(db_obj, "db_file", None),
            ]
        )
        engine = getattr(db_obj, "engine", None)
        url = getattr(engine, "url", None) if engine is not None else None
        if url is not None:
            candidates.append(getattr(url, "database", None))

    for cand in candidates:
        if not cand:
            continue
        p = str(cand).strip()
        if p and os.path.isfile(p):
            return p

    data_root = _astrbot_data_root()
    for name in ("data_v4.db", "data.db"):
        fallback = data_root / name
        if fallback.is_file():
            return str(fallback)
    return str(data_root / "data_v4.db")


def _format_ts(val: Any) -> str:
    if val is None or val == "":
        return ""
    if isinstance(val, (int, float)):
        ts = float(val)
        if ts > 1e12:
            ts /= 1000.0
        if ts <= 0:
            return ""
        try:
            return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M")
        except (OSError, ValueError, OverflowError):
            return ""
    text = str(val).strip()
    if len(text) >= 16 and ("-" in text or "T" in text):
        return text[:16].replace("T", " ")
    return text[:20]


def discover_im_sessions_sync(
    db_path: str,
    *,
    extra_umos: list[str] | tuple[str, ...] = (),
    limit: int = 120,
) -> list[dict[str, Any]]:
    """只读扫描 AstrBot 会话表，去重合并后返回所有已接入群聊/频道/私聊会话。"""
    sessions: dict[str, dict[str, Any]] = {}

    if db_path and os.path.isfile(db_path):
        conn: sqlite3.Connection | None = None
        try:
            uri = Path(db_path).resolve().as_uri() + "?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=3.0)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            tables = {
                row[0]
                for row in cur.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }

            table_name = ""
            for cand_table in ("conversations_v3", "conversations", "conversation"):
                if cand_table in tables:
                    table_name = cand_table
                    break

            if table_name:
                cols = {
                    row[1]
                    for row in cur.execute(f"PRAGMA table_info({table_name})").fetchall()
                }
                umo_col = "umo" if "umo" in cols else ("user_id" if "user_id" in cols else "")
                if umo_col:
                    sel_cols = [umo_col]
                    if "platform_id" in cols:
                        sel_cols.append("platform_id")
                    if "title" in cols:
                        sel_cols.append("title")
                    if "updated_at" in cols:
                        sel_cols.append("updated_at")
                    elif "created_at" in cols:
                        sel_cols.append("created_at")

                    order_col = (
                        "updated_at"
                        if "updated_at" in cols
                        else ("created_at" if "created_at" in cols else umo_col)
                    )
                    sql = (
                        f"SELECT {', '.join(sel_cols)} FROM {table_name} "
                        f"WHERE {umo_col} IS NOT NULL AND {umo_col} != '' "
                        f"ORDER BY {order_col} DESC LIMIT ?"
                    )
                    rows = cur.execute(sql, (max(limit * 3, 200),)).fetchall()
                    for row in rows:
                        umo = str(row[umo_col] or "").strip()
                        if not umo:
                            continue
                        if umo in sessions:
                            sessions[umo]["conversation_count"] += 1
                            continue
                        plat = str(row["platform_id"] or "").strip() if "platform_id" in cols else ""
                        title = str(row["title"] or "").strip() if "title" in cols else ""
                        ts_raw = (
                            row["updated_at"]
                            if "updated_at" in cols
                            else (row["created_at"] if "created_at" in cols else "")
                        )
                        meta = parse_umo_meta(umo, plat)
                        sessions[umo] = {
                            **meta,
                            "title": title,
                            "updated_at": _format_ts(ts_raw),
                            "conversation_count": 1,
                            "from_db": True,
                        }
                        if len(sessions) >= limit:
                            break
        except Exception as exc:  # noqa: BLE001
            logger.debug("[openbot-bridge] 扫描 AstrBot 会话表失败: %s", exc)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass

    # 把配置里已经填过但数据库还没记录的 UMO 也合并进来
    for raw_umo in extra_umos or ():
        umo = str(raw_umo or "").strip()
        if not umo or umo in sessions:
            continue
        meta = parse_umo_meta(umo)
        sessions[umo] = {
            **meta,
            "title": "",
            "updated_at": "",
            "conversation_count": 0,
            "from_db": False,
        }

    return list(sessions.values())


def _save_plugin_config(config: Any) -> bool:
    save = getattr(config, "save_config", None)
    if callable(save):
        save()
        return True
    return False


def _ensure_group(config: Any, group: str) -> dict[str, Any]:
    current = config.get(group) if hasattr(config, "get") else None
    if not isinstance(current, dict):
        current = {}
        config[group] = current
    return current


class BridgeDashboardService:
    """封装 OpenBot Bridge 独立可视化面板的全部业务操作。"""

    def __init__(self, plugin: Any) -> None:
        self.plugin = plugin

    def _cfg(self, group: str, key: str, default: Any = None) -> Any:
        return self.plugin._cfg(group, key, default)

    async def _discover_sessions(self) -> list[dict[str, Any]]:
        allowed = parse_str_list(self._cfg("bridge_general", "allowed_umos", []))
        forward = parse_str_list(self._cfg("bridge_general", "forward_umos", []))
        extra = list(dict.fromkeys([*allowed, *forward]))
        conv_mgr = self.plugin._conversation_manager()
        db_path = resolve_astrbot_db_path(conv_mgr)
        rows = await asyncio.to_thread(
            discover_im_sessions_sync, db_path, extra_umos=extra, limit=120
        )
        allowed_set = set(allowed)
        forward_set = set(forward)
        for row in rows:
            umo = row["umo"]
            row["is_allowed"] = umo in allowed_set
            row["is_forward"] = umo in forward_set
        return rows

    async def build_overview(self, *, force_refresh_agents: bool = False) -> dict[str, Any]:
        """构建面板所需的完整概览快照。"""
        agents: list[dict[str, Any]] = []
        openbot_connected = False
        openbot_error = ""

        try:
            raw_agents = await self.plugin.client.list_agents(
                force_refresh=force_refresh_agents
            )
            openbot_connected = True
            target_cfg = str(self._cfg("bridge_general", "target_agent", "") or "").strip()
            target_lower = target_cfg.lower()

            for item in raw_agents or []:
                if not isinstance(item, dict):
                    continue
                aid = str(item.get("id") or "").strip()
                name = str(item.get("name") or aid).strip()
                routines = item.get("routines")
                routine_count = len(routines) if isinstance(routines, list) else 0
                is_default = bool(
                    target_lower
                    and (name.lower() == target_lower or aid.lower() == target_lower)
                )
                agents.append(
                    {
                        "id": aid,
                        "name": name,
                        "short_id": aid[-8:] if len(aid) > 8 else aid,
                        "routine_count": routine_count,
                        "inflight": int(self.plugin.tasks.inflight(aid)),
                        "is_default": is_default,
                    }
                )
        except Exception as exc:  # noqa: BLE001
            openbot_error = str(exc)

        sessions = await self._discover_sessions()
        active_tasks = self.plugin.tasks.active_records()
        recent_tasks = self.plugin.tasks.recent_records(limit=25)
        counts = self.plugin.tasks.counts()
        conn_info = self.plugin.client.connection_info()

        all_tools = self.plugin._get_exposed_tools("all")
        mcp_count = sum(1 for t in all_tools if self.plugin._is_mcp_tool(t))
        plugin_tool_count = len(all_tools) - mcp_count

        def _serialize_task(rec: Any) -> dict[str, Any]:
            now = time.time()
            created = float(getattr(rec, "created_at", 0.0) or 0.0)
            elapsed = max(0, int(now - created)) if created > 0 else 0
            is_active_attr = getattr(rec, "is_active", False)
            active_val = bool(is_active_attr() if callable(is_active_attr) else is_active_attr)
            return {
                "short_id": str(getattr(rec, "short_id", "")),
                "delivery_id": str(getattr(rec, "delivery_id", "")),
                "agent_name": str(getattr(rec, "agent_name", "")),
                "agent_id": str(getattr(rec, "agent_id", "")),
                "umo": str(getattr(rec, "umo", "")),
                "status": str(getattr(rec, "status", "")),
                "active": active_val,
                "preview": str(getattr(rec, "task_preview", "") or "")[:120],
                "progress_stage": str(getattr(rec, "progress", "") or ""),
                "progress_percent": None,
                "delivery_mode": str(getattr(rec, "delivery_mode", "") or ""),
                "elapsed_seconds": elapsed,
                "created_at": _format_ts(created),
                "error": str(getattr(rec, "error", "") or "")[:160],
            }

        target_agent = str(self._cfg("bridge_general", "target_agent", "") or "").strip()
        allowed_umos = parse_str_list(self._cfg("bridge_general", "allowed_umos", []))
        forward_umos = parse_str_list(self._cfg("bridge_general", "forward_umos", []))
        allowed_senders = parse_str_list(
            self._cfg("bridge_general", "allowed_sender_ids", [])
        )

        group_count = sum(
            1 for s in sessions if s["chat_type"] in ("group", "channel")
        )
        private_count = sum(1 for s in sessions if s["chat_type"] == "private")

        return {
            "version": VERSION,
            "checked_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "uptime": uptime_text(time.time() - float(getattr(self.plugin, "_boot_at", time.time()))),
            "summary": {
                "openbot_connected": openbot_connected,
                "openbot_error": openbot_error,
                "openbot_url": str(conn_info.get("base_url") or conn_info.get("url") or ""),
                "agent_count": len(agents),
                "target_agent": target_agent,
                "session_count": len(sessions),
                "group_count": group_count,
                "private_count": private_count,
                "allowed_umo_count": len(allowed_umos),
                "forward_umo_count": len(forward_umos),
                "callback_running": bool(self.plugin.callback.running),
                "callback_url": str(getattr(self.plugin.callback, "url", "") or ""),
                "management_allowed": bool(self.plugin.callback.management_allowed()),
                "plugin_tools_count": plugin_tool_count,
                "mcp_tools_count": mcp_count,
                "host_chat_available": bool(self.plugin.relay.available()),
                "active_tasks": len(active_tasks),
                "hour_deliveries": int(self.plugin.tasks.hour_deliveries()),
                "task_counts": counts,
                "async_delivery_mode": default_delivery_mode(self._cfg),
                "last_error": str(
                    self.plugin.tasks.last_error or self.plugin.client.last_error or ""
                ),
            },
            "config": {
                "bridge_general": {
                    "target_agent": target_agent,
                    "only_admin": as_bool(self._cfg("bridge_general", "only_admin", True), True),
                    "allowed_sender_ids": allowed_senders,
                    "allowed_umos": allowed_umos,
                    "forward_all": as_bool(self._cfg("bridge_general", "forward_all", False), False),
                    "forward_umos": forward_umos,
                    "forward_group_require_at": as_bool(
                        self._cfg("bridge_general", "forward_group_require_at", True), True
                    ),
                    "max_all_targets": as_int(
                        self._cfg("bridge_general", "max_all_targets", 3), 3
                    ),
                    "user_cooldown_seconds": as_int(
                        self._cfg("bridge_general", "user_cooldown_seconds", 0), 0
                    ),
                    "max_concurrent_per_umo": as_int(
                        self._cfg("bridge_general", "max_concurrent_per_umo", 3), 3
                    ),
                    "dedup_window_seconds": as_int(
                        self._cfg("bridge_general", "dedup_window_seconds", 45), 45
                    ),
                    "sync_push_to_context": as_bool(
                        self._cfg("bridge_general", "sync_push_to_context", True), True
                    ),
                    "sync_context_max_chars": clamp_sync_context_chars(
                        self._cfg("bridge_general", "sync_context_max_chars", 2000)
                    ),
                },
                "subagent": {
                    "enable_subagent_tools": as_bool(
                        self._cfg("subagent", "enable_subagent_tools", True), True
                    ),
                    "sync_timeout_seconds": as_int(
                        self._cfg("subagent", "sync_timeout_seconds", 90), 90
                    ),
                    "routing_hint": str(
                        self._cfg("subagent", "routing_hint", "") or ""
                    ),
                    "async_delivery_mode": default_delivery_mode(self._cfg),
                    "relay_fallback_to_direct": as_bool(
                        self._cfg("subagent", "relay_fallback_to_direct", True), True
                    ),
                    "relay_max_chars": clamp_relay_max_chars(
                        self._cfg("subagent", "relay_max_chars", 4000)
                    ),
                    "relay_timeout_seconds": int(
                        clamp_relay_timeout(
                            self._cfg("subagent", "relay_timeout_seconds", 120)
                        )
                    ),
                },
                "batcher": {
                    "batch_window_seconds": clamp_int(
                        self._cfg("batcher", "batch_window_seconds", 12), 12, 3, 60
                    ),
                    "quiet_hours_enabled": as_bool(
                        self._cfg("batcher", "quiet_hours_enabled", False), False
                    ),
                    "quiet_hours_range": str(
                        self._cfg("batcher", "quiet_hours_range", "23:30-08:00")
                        or "23:30-08:00"
                    ),
                    "quiet_hours_exempt_urgent": as_bool(
                        self._cfg("batcher", "quiet_hours_exempt_urgent", True), True
                    ),
                },
                "progress": {
                    "enable_progress": as_bool(
                        self._cfg("progress", "enable_progress", True), True
                    ),
                    "progress_notify_enabled": as_bool(
                        self._cfg("progress", "progress_notify_enabled", False), False
                    ),
                    "progress_notify_min_interval": clamp_int(
                        self._cfg("progress", "progress_notify_min_interval", 60),
                        60,
                        10,
                        3600,
                    ),
                    "progress_history_limit": clamp_int(
                        self._cfg("progress", "progress_history_limit", 10), 10, 5, 50
                    ),
                },
                "inbound": {
                    "enable_reference": as_bool(
                        self._cfg("inbound", "enable_reference", True), True
                    ),
                    "enable_media": as_bool(self._cfg("inbound", "enable_media", True), True),
                    "enable_history": as_bool(
                        self._cfg("inbound", "enable_history", True), True
                    ),
                    "max_history_messages": clamp_int(
                        self._cfg("inbound", "max_history_messages", 5), 5, 1, 20
                    ),
                    "max_history_chars": clamp_int(
                        self._cfg("inbound", "max_history_chars", 800), 800, 200, 3000
                    ),
                    "max_ref_chars": clamp_int(
                        self._cfg("inbound", "max_ref_chars", 500), 500, 100, 2000
                    ),
                    "media_max_files": clamp_int(
                        self._cfg("inbound", "media_max_files", 9), 9, 1, 20
                    ),
                },
            },
            "agents": agents,
            "sessions": sessions,
            "active_tasks": [_serialize_task(r) for r in active_tasks],
            "recent_tasks": [_serialize_task(r) for r in recent_tasks],
        }

    async def apply_selection_update(self, payload: dict[str, Any]) -> dict[str, Any]:
        """保存默认目标助手、会话白名单、全量转发列表与基础放行开关。"""
        if not isinstance(payload, dict):
            raise ValueError("请求体必须是 JSON 对象")

        general = _ensure_group(self.plugin.config, "bridge_general")
        if "target_agent" in payload:
            general["target_agent"] = str(payload.get("target_agent") or "").strip()
        if "only_admin" in payload:
            general["only_admin"] = as_bool(payload.get("only_admin"), False)
        if "forward_all" in payload:
            general["forward_all"] = as_bool(payload.get("forward_all"), False)
        if "forward_group_require_at" in payload:
            general["forward_group_require_at"] = as_bool(
                payload.get("forward_group_require_at"), False
            )
        if "allowed_umos" in payload:
            general["allowed_umos"] = parse_str_list(payload.get("allowed_umos"))
        if "forward_umos" in payload:
            general["forward_umos"] = parse_str_list(payload.get("forward_umos"))
        if "allowed_sender_ids" in payload:
            general["allowed_sender_ids"] = parse_str_list(
                payload.get("allowed_sender_ids")
            )

        if "routing_hint" in payload or "enable_subagent_tools" in payload:
            sub = _ensure_group(self.plugin.config, "subagent")
            if "routing_hint" in payload:
                sub["routing_hint"] = str(payload.get("routing_hint") or "").strip()
            if "enable_subagent_tools" in payload:
                sub["enable_subagent_tools"] = as_bool(
                    payload.get("enable_subagent_tools"), False
                )

        _save_plugin_config(self.plugin.config)
        return await self.build_overview(force_refresh_agents=False)

    async def apply_settings_update(self, payload: dict[str, Any]) -> dict[str, Any]:
        """保存回传方式、夜间免打扰、进度心跳、入站上下文与限流策略。"""
        if not isinstance(payload, dict):
            raise ValueError("请求体必须是 JSON 对象")

        bg = payload.get("bridge_general")
        if isinstance(bg, dict):
            general = _ensure_group(self.plugin.config, "bridge_general")
            if "max_all_targets" in bg:
                general["max_all_targets"] = max(0, min(50, int(bg["max_all_targets"])))
            if "user_cooldown_seconds" in bg:
                general["user_cooldown_seconds"] = max(
                    0, min(3600, int(bg["user_cooldown_seconds"]))
                )
            if "max_concurrent_per_umo" in bg:
                general["max_concurrent_per_umo"] = max(
                    0, min(20, int(bg["max_concurrent_per_umo"]))
                )
            if "dedup_window_seconds" in bg:
                general["dedup_window_seconds"] = max(
                    0, min(600, int(bg["dedup_window_seconds"]))
                )
            if "sync_push_to_context" in bg:
                general["sync_push_to_context"] = as_bool(bg["sync_push_to_context"], False)
            if "sync_context_max_chars" in bg:
                general["sync_context_max_chars"] = clamp_sync_context_chars(
                    bg["sync_context_max_chars"]
                )

        sub_in = payload.get("subagent")
        if isinstance(sub_in, dict):
            sub = _ensure_group(self.plugin.config, "subagent")
            if "enable_subagent_tools" in sub_in:
                sub["enable_subagent_tools"] = as_bool(sub_in["enable_subagent_tools"], False)
            if "sync_timeout_seconds" in sub_in:
                sub["sync_timeout_seconds"] = max(
                    10, min(120, int(sub_in["sync_timeout_seconds"]))
                )
            if "routing_hint" in sub_in:
                sub["routing_hint"] = str(sub_in["routing_hint"] or "").strip()
            if "async_delivery_mode" in sub_in:
                mode = str(sub_in["async_delivery_mode"] or "").strip().lower()
                if mode not in VALID_DELIVERY_MODES:
                    raise ValueError(f"不支持的回传方式：{mode}")
                sub["async_delivery_mode"] = normalize_delivery_mode(mode, "relay")
            if "relay_fallback_to_direct" in sub_in:
                sub["relay_fallback_to_direct"] = as_bool(
                    sub_in["relay_fallback_to_direct"], False
                )
            if "relay_max_chars" in sub_in:
                sub["relay_max_chars"] = clamp_relay_max_chars(
                    sub_in["relay_max_chars"]
                )
            if "relay_timeout_seconds" in sub_in:
                sub["relay_timeout_seconds"] = int(
                    clamp_relay_timeout(sub_in["relay_timeout_seconds"])
                )

        bat_in = payload.get("batcher")
        if isinstance(bat_in, dict):
            bat = _ensure_group(self.plugin.config, "batcher")
            if "batch_window_seconds" in bat_in:
                bat["batch_window_seconds"] = clamp_int(
                    bat_in["batch_window_seconds"], 12, 3, 60
                )
            if "quiet_hours_enabled" in bat_in:
                bat["quiet_hours_enabled"] = as_bool(bat_in["quiet_hours_enabled"], False)
            if "quiet_hours_range" in bat_in:
                bat["quiet_hours_range"] = (
                    str(bat_in["quiet_hours_range"] or "23:30-08:00").strip()
                    or "23:30-08:00"
                )
            if "quiet_hours_exempt_urgent" in bat_in:
                bat["quiet_hours_exempt_urgent"] = as_bool(
                    bat_in["quiet_hours_exempt_urgent"], False
                )

        prog_in = payload.get("progress")
        if isinstance(prog_in, dict):
            prog = _ensure_group(self.plugin.config, "progress")
            if "enable_progress" in prog_in:
                prog["enable_progress"] = as_bool(prog_in["enable_progress"], False)
            if "progress_notify_enabled" in prog_in:
                prog["progress_notify_enabled"] = as_bool(
                    prog_in["progress_notify_enabled"], False
                )
            if "progress_notify_min_interval" in prog_in:
                prog["progress_notify_min_interval"] = clamp_int(
                    prog_in["progress_notify_min_interval"], 60, 10, 3600
                )
            if "progress_history_limit" in prog_in:
                prog["progress_history_limit"] = clamp_int(
                    prog_in["progress_history_limit"], 10, 5, 50
                )

        inb_in = payload.get("inbound")
        if isinstance(inb_in, dict):
            inb = _ensure_group(self.plugin.config, "inbound")
            if "enable_reference" in inb_in:
                inb["enable_reference"] = as_bool(inb_in["enable_reference"], False)
            if "enable_media" in inb_in:
                inb["enable_media"] = as_bool(inb_in["enable_media"], False)
            if "enable_history" in inb_in:
                inb["enable_history"] = as_bool(inb_in["enable_history"], False)
            if "max_history_messages" in inb_in:
                inb["max_history_messages"] = clamp_int(
                    inb_in["max_history_messages"], 5, 1, 20
                )
            if "max_history_chars" in inb_in:
                inb["max_history_chars"] = clamp_int(
                    inb_in["max_history_chars"], 800, 200, 3000
                )
            if "max_ref_chars" in inb_in:
                inb["max_ref_chars"] = clamp_int(
                    inb_in["max_ref_chars"], 500, 100, 2000
                )
            if "media_max_files" in inb_in:
                inb["media_max_files"] = clamp_int(
                    inb_in["media_max_files"], 9, 1, 20
                )

        _save_plugin_config(self.plugin.config)
        return await self.build_overview(force_refresh_agents=False)

    async def probe_agent(self, agent_id: str) -> dict[str, Any]:
        """无副作用探测指定 OpenBot 助手的连接状态与待办项。"""
        aid = str(agent_id or "").strip()
        if not aid:
            raise ValueError("agent_id 不能为空")
        started = time.perf_counter()
        client = self.plugin.client
        checked = getattr(client, "get_pending_checked", None)
        if callable(checked):
            reachable, pending = await checked(aid)
        else:
            # 兼容旧客户端：连不上会抛异常，{} 只能当“探测失败”
            try:
                pending = await client.get_pending(aid)
                reachable = isinstance(pending, dict) and bool(pending)
            except Exception:  # noqa: BLE001
                reachable, pending = False, {}
        latency_ms = int((time.perf_counter() - started) * 1000)
        prompts = pending.get("prompts") if isinstance(pending, dict) else []
        approvals = pending.get("approvals") if isinstance(pending, dict) else []
        takeovers = pending.get("browserTakeovers") if isinstance(pending, dict) else []
        pending_count = (
            (len(prompts) if isinstance(prompts, list) else 0)
            + (len(approvals) if isinstance(approvals, list) else 0)
            + (len(takeovers) if isinstance(takeovers, list) else 0)
        )
        if not reachable:
            summary = "探测失败：连不上本机 OpenBot 或该助手不存在"
        elif pending_count:
            summary = pending_summary(pending)
        else:
            summary = "空闲可用"
        return {
            "agent_id": aid,
            "reachable": reachable,
            "latency_ms": latency_ms,
            "pending_count": pending_count,
            "pending_summary": summary,
        }

    async def cancel_task(self, task_id: str) -> dict[str, Any]:
        """取消指定短号或投递号的在途任务。"""
        token = str(task_id or "").strip().lstrip("#")
        if not token:
            raise ValueError("task_id 不能为空")
        record = self.plugin.tasks.find_global(token)
        if record is None:
            raise ValueError(f"未找到任务 #{token}")
        cancelled = await self.plugin.tasks.cancel(record.umo, record.short_id)
        return {
            "cancelled_count": len(cancelled),
            "cancelled_ids": [r.short_id for r in cancelled],
            "overview": await self.build_overview(force_refresh_agents=False),
        }
