"""反向工具回调服务：让 OpenBot 子代理调用 AstrBot 的工具、MCP、技能与脚本。

安全基线：
* 仅监听 127.0.0.1，Host 头白名单校验，请求体上限 4 MB，全局并发 16；
* 所有接口都要 Bearer 令牌（每次启动重新生成）；
* 管理类操作（改 MCP 配置、写/删技能、跑脚本）可被 allow_management_ops 一键关闭；
* 技能脚本子进程只继承白名单环境变量，绝不带 API key；
* 所有写操作与工具调用都落审计日志（不含密钥）。
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import secrets
import shutil
import signal
import sys
import time
from pathlib import Path
from typing import Any

from aiohttp import web

from astrbot.api import logger

try:
    from astrbot.core.skills.skill_manager import SkillManager  # noqa: F401
    from astrbot.core.utils.astrbot_path import get_astrbot_skills_path
except ImportError:  # pragma: no cover
    get_astrbot_skills_path = None  # type: ignore[assignment]

from .client import OpenBotClient
from .tasks import TaskManager
from .utils import (
    VALID_DELIVERY_MODES,
    VERSION,
    _default_callback_dir,
    as_bool,
    as_float,
    as_int,
    audit_log,
    backups_dir,
    bridge_log,
    preview,
)

ALLOWED_HOSTS = {"127.0.0.1", "localhost", "::1", "[::1]"}
MAX_BODY_BYTES = 4 * 1024 * 1024
MAX_MEDIA_FILES = 9
MAX_TEXT_FILE_BYTES = 512 * 1024

# 技能脚本允许继承的环境变量（其余全部丢弃，防止读到 API key）
# 刻意不传 APPDATA / LOCALAPPDATA / HOMEDRIVE / HOMEPATH：
# 那里放着 OpenBot 的 token、AstrBot 配置等本地凭据，脚本不需要也不应该知道。
_ENV_WHITELIST = (
    "PATH",
    "PATHEXT",
    "SYSTEMROOT",
    "SYSTEMDRIVE",
    "WINDIR",
    "COMSPEC",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "PYTHONIOENCODING",
    "PYTHONUTF8",
    "PYTHONPATH",
    "LANG",
    "LC_ALL",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
)
_ENV_BLOCK_HINTS = ("KEY", "TOKEN", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL")

# 技能脚本单路输出上限（字节）：超过就终止脚本，避免把 AstrBot 内存打爆
MAX_SCRIPT_OUTPUT_BYTES = 2 * 1024 * 1024
_SCRIPT_READ_CHUNK = 64 * 1024


class _SyntheticEvent:
    """没有真实 IM 会话时给 AstrBot 插件工具用的最小事件对象。

    刻意按最小权限构造：role=member、is_admin() 为 False，
    免得子代理借助回调绕过 AstrBot 里的管理员校验。
    """

    def __init__(self, umo: str = "", sender_id: str = ""):
        self.unified_msg_origin = umo or "webchat:FriendMessage:openbot_subagent"
        self._sender_id = sender_id or "openbot_subagent"
        self._result: Any = None
        self.role = "member"

    def is_admin(self) -> bool:
        return False

    def get_sender_id(self) -> str:
        return self._sender_id

    def get_sender_name(self) -> str:
        return self._sender_id

    def get_message_str(self) -> str:
        return ""

    def get_group_id(self) -> str:
        return ""

    def is_private_chat(self) -> bool:
        return True

    def set_result(self, result: Any) -> None:
        self._result = result

    def get_result(self) -> Any:
        return self._result

    def plain_result(self, text: str) -> str:
        return text


def safe_subprocess_env() -> dict[str, str]:
    """只保留白名单环境变量，并过滤任何疑似密钥。"""
    env: dict[str, str] = {}
    for name in _ENV_WHITELIST:
        value = os.environ.get(name)
        if not value:
            continue
        upper = name.upper()
        if any(hint in upper for hint in _ENV_BLOCK_HINTS):
            continue
        env[name] = value
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.setdefault("PYTHONUTF8", "1")
    return env


def _strict_bool(value: Any) -> bool | None:
    """只接受明确的布尔写法；无法判定时返回 None（调用方必须报 400）。

    不能用 bool()：字符串 "false" / "0" / "no" 会被当成 True。
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in ("1", "true", "yes", "on", "y", "t", "是", "开"):
            return True
        if text in ("0", "false", "no", "off", "n", "f", "否", "关"):
            return False
    return None


async def _kill_process_tree(proc: asyncio.subprocess.Process) -> None:
    """超时时连同子进程一起杀掉，避免脚本留下孤儿进程。"""
    if proc.returncode is not None:
        return
    if os.name == "nt":
        try:
            killer = await asyncio.create_subprocess_exec(
                "taskkill",
                "/F",
                "/T",
                "/PID",
                str(proc.pid),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await killer.wait()
        except Exception:  # noqa: BLE001
            pass
    else:
        # POSIX：脚本跑在新进程组里，杀整组才能带走它自己拉起的子进程
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except Exception:  # noqa: BLE001
            pass
    try:
        proc.kill()
    except ProcessLookupError:
        pass


def _close_process_pipes(proc: asyncio.subprocess.Process) -> None:
    """回收子进程的管道 transport，避免被取消后留下「未关闭的 transport」告警。"""
    transport = getattr(proc, "_transport", None)
    close = getattr(transport, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # noqa: BLE001
            pass


async def _read_capped(stream: Any, limit: int) -> tuple[bytes, bool]:
    """流式读取并限制总字节数；超限返回 overflow=True，调用方必须终止脚本。"""
    if stream is None:
        return b"", False
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = await stream.read(_SCRIPT_READ_CHUNK)
        if not chunk:
            break
        if total + len(chunk) > limit:
            keep = max(0, limit - total)
            if keep:
                chunks.append(chunk[:keep])
            return b"".join(chunks), True
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks), False


async def _communicate_capped(
    proc: asyncio.subprocess.Process,
) -> tuple[bytes, bytes, bool]:
    """同时读 stdout/stderr（带上限），返回 (out, err, overflow)。

    任一流超限就立刻杀掉整棵进程树：否则脚本会卡在写满的管道上，
    另一个流永远等不到 EOF，最终只会拖到 timeout 报 504，而不是 413。
    """
    out_task = asyncio.create_task(_read_capped(proc.stdout, MAX_SCRIPT_OUTPUT_BYTES))
    err_task = asyncio.create_task(_read_capped(proc.stderr, MAX_SCRIPT_OUTPUT_BYTES))
    results: dict[Any, tuple[bytes, bool]] = {}
    pending: set[Any] = {out_task, err_task}
    try:
        while pending:
            done, pending = await asyncio.wait(
                pending, return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                results[task] = task.result()
            if any(over for _data, over in results.values()):
                await _kill_process_tree(proc)
                leftovers = list(pending)
                for task in leftovers:
                    task.cancel()
                if leftovers:
                    await asyncio.gather(*leftovers, return_exceptions=True)
                pending = set()
                break
    except BaseException:
        for task in (out_task, err_task):
            task.cancel()
        raise

    out_b, out_over = results.get(out_task, (b"", True))
    err_b, err_over = results.get(err_task, (b"", True))
    overflow = bool(out_over or err_over)
    if overflow:
        await _kill_process_tree(proc)
    try:
        await proc.wait()
    except Exception:  # noqa: BLE001
        pass
    if overflow:
        _close_process_pipes(proc)
    return out_b, err_b, overflow


class CallbackServer:
    """反向回调 HTTP 服务的生命周期与全部路由。"""

    def __init__(
        self,
        plugin: Any,
        client: OpenBotClient,
        tasks: TaskManager,
        cfg: Any,
        version: str = VERSION,
    ) -> None:
        self.plugin = plugin
        self.client = client
        self.tasks = tasks
        self._cfg = cfg
        self.version = version

        self.runner: web.AppRunner | None = None
        self.url = ""
        self.token = ""
        self._lock = asyncio.Lock()
        self._sem: asyncio.Semaphore | None = None
        self._script_sem: asyncio.Semaphore | None = None
        self._started_at = time.time()

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    @property
    def running(self) -> bool:
        return self.runner is not None

    async def ensure(self) -> None:
        """启动服务（幂等），地址与令牌写入 callback 目录。"""
        async with self._lock:
            if self.runner is not None:
                return
            self.token = secrets.token_urlsafe(32)
            concurrency = as_int(self._cfg("callback", "max_concurrency", 16), 16) or 16
            self._sem = asyncio.Semaphore(max(1, concurrency))
            script_limit = (
                as_int(self._cfg("callback", "skill_script_concurrency", 2), 2) or 2
            )
            self._script_sem = asyncio.Semaphore(max(1, script_limit))

            app = web.Application(
                client_max_size=MAX_BODY_BYTES,
                middlewares=[self._host_middleware],
            )
            app.router.add_get("/health", self._limited(self._handle_health))
            app.router.add_post("/v1/im/send", self._limited(self._handle_im_send))
            app.router.add_post("/v1/host/chat", self._limited(self._handle_host_chat))
            app.router.add_post(
                "/v1/tasks/{task_id}/progress",
                self._limited(self._handle_task_progress),
            )
            app.router.add_get("/v1/tools", self._limited(self._handle_list_tools))
            app.router.add_post("/v1/tools/{name}/call", self._limited(self._handle_call_tool))
            app.router.add_get(
                "/v1/mcp/servers", self._limited(self._handle_list_mcp_servers)
            )
            app.router.add_post(
                "/v1/mcp/servers/{server}/tools/{tool}/call",
                self._limited(self._handle_call_mcp_tool),
            )
            app.router.add_post(
                "/v1/mcp/servers/{server}/action",
                self._limited(self._handle_manage_mcp_server),
            )
            app.router.add_get("/v1/skills", self._limited(self._handle_list_skills))
            app.router.add_post("/v1/skills", self._limited(self._handle_create_skill))
            app.router.add_get(
                "/v1/skills/{name}/file", self._limited(self._handle_read_skill_file)
            )
            app.router.add_post(
                "/v1/skills/{name}/action", self._limited(self._handle_manage_skill)
            )
            app.router.add_post(
                "/v1/skills/{name}/run_script",
                self._limited(self._handle_run_skill_script),
            )

            runner = web.AppRunner(app, access_log=None)
            await runner.setup()

            preferred_port = as_int(self._cfg("callback", "port", 16185), 16185) or 16185
            bound_port = preferred_port
            site: web.TCPSite | None = None
            for attempt in range(3):
                try:
                    site = web.TCPSite(runner, "127.0.0.1", preferred_port)
                    await site.start()
                    bound_port = preferred_port
                    break
                except OSError:
                    if attempt < 2:
                        await asyncio.sleep(0.3)
                    else:
                        site = web.TCPSite(runner, "127.0.0.1", 0)
                        await site.start()
                        server = getattr(site, "_server", None)
                        sockets = getattr(server, "sockets", None)
                        if sockets:
                            bound_port = sockets[0].getsockname()[1]

            self.runner = runner
            self.url = f"http://127.0.0.1:{bound_port}"
            self._write_connection_files()
            bridge_log(
                "info",
                "callback server started",
                url=self.url,
                allow_management_ops=self.management_allowed(),
            )
            logger.info("[openbot-bridge] 反向工具回调服务已启动：%s", self.url)

    def _write_connection_files(self) -> None:
        cb_dir = _default_callback_dir()
        try:
            cb_dir.mkdir(parents=True, exist_ok=True)
            (cb_dir / "url").write_text(self.url, encoding="utf-8")
            (cb_dir / "token").write_text(self.token, encoding="utf-8")
        except OSError as exc:
            logger.warning("[openbot-bridge] 写回调连接文件失败：%s", exc)
            return
        if os.name == "nt":
            self._harden_acl(cb_dir)

    @staticmethod
    def _harden_acl(path: Path) -> None:
        """best-effort 收紧目录权限：仅当前用户可读写。"""
        try:
            import getpass
            import subprocess

            user = getpass.getuser()
            subprocess.run(
                [
                    "icacls",
                    str(path),
                    "/inheritance:r",
                    "/grant:r",
                    f"{user}:(OI)(CI)F",
                ],
                capture_output=True,
                timeout=8,
                check=False,
            )
        except Exception:  # noqa: BLE001
            pass

    async def cleanup(self) -> None:
        if self.runner is not None:
            try:
                await self.runner.cleanup()
            except Exception as exc:  # noqa: BLE001
                logger.warning("[openbot-bridge] 关闭回调服务失败：%s", exc)
            self.runner = None

        cb_dir = _default_callback_dir()
        for name, expected in (("url", self.url), ("token", self.token)):
            path = cb_dir / name
            try:
                current = path.read_text(encoding="utf-8").strip()
            except OSError:
                continue
            # 只删自己写的那份，别误删别的实例的连接信息
            if expected and current == expected:
                try:
                    path.unlink()
                except OSError:
                    pass
        self.url = ""
        self.token = ""

    # ------------------------------------------------------------------
    # 基础设施
    # ------------------------------------------------------------------
    @web.middleware
    async def _host_middleware(self, request: web.Request, handler: Any) -> web.StreamResponse:
        host = (request.host or "").strip().lower()
        if host.startswith("["):
            name = host.split("]", 1)[0] + "]"
        elif ":" in host:
            name = host.rsplit(":", 1)[0]
        else:
            name = host
        if name not in ALLOWED_HOSTS:
            bridge_log("warning", "callback host rejected", host=host)
            return web.json_response({"error": "host not allowed"}, status=403)
        return await handler(request)

    def _limited(self, handler: Any) -> Any:
        async def _wrapped(request: web.Request) -> web.StreamResponse:
            semaphore = self._sem or asyncio.Semaphore(1)
            async with semaphore:
                return await handler(request)

        return _wrapped

    def _check_auth(self, request: web.Request) -> bool:
        header = request.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return False
        token = header[7:].strip()
        return bool(self.token and secrets.compare_digest(token, self.token))

    def _unauthorized(self) -> web.Response:
        return web.json_response({"error": "unauthorized"}, status=401)

    def management_allowed(self) -> bool:
        return as_bool(self._cfg("callback", "allow_management_ops", True), True)

    def _management_blocked(self) -> web.Response:
        return web.json_response(
            {
                "status": "error",
                "error": "管理类操作已被插件配置关闭（callback.allow_management_ops=false）。",
            },
            status=403,
        )

    @staticmethod
    async def _read_json(request: web.Request) -> dict[str, Any]:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return {}
        return body if isinstance(body, dict) else {}

    def _resolve_event(self, body: dict[str, Any]) -> Any:
        umo = str(body.get("umo") or "").strip()
        token = str(body.get("task_token") or "").strip()
        if not umo and token:
            umo = self.tasks.umo_for_token(token)
        sender_id = str(body.get("sender_id") or "").strip()
        return self.plugin.event_for(umo, sender_id)

    async def _invoke_with_timeout(self, tool: Any, arguments: dict[str, Any], event: Any) -> str:
        timeout = as_float(self._cfg("callback", "tool_call_timeout_seconds", 120), 120.0)
        return await asyncio.wait_for(
            self.plugin._invoke_astrbot_tool(tool, arguments, event=event),
            timeout=max(5.0, timeout),
        )

    # ------------------------------------------------------------------
    # /health
    # ------------------------------------------------------------------
    async def _handle_health(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        all_tools = self.plugin._get_exposed_tools("all")
        mcp_tools = [tool for tool in all_tools if self.plugin._is_mcp_tool(tool)]
        plugin_tools = len(all_tools) - len(mcp_tools)
        sm = self.plugin._get_skill_manager()
        skills_count = (
            len(sm.list_skills(active_only=False, runtime="local", include_same_names=False))
            if sm is not None
            else 0
        )
        servers = self.plugin._build_mcp_servers_summary()
        active = self.tasks.active_records()
        return web.json_response(
            {
                "status": "ok",
                "version": self.version,
                "callback_url": self.url,
                "uptime_seconds": int(time.time() - self._started_at),
                "active_tasks": len(active),
                "active_task_ids": [record.short_id for record in active[:10]],
                "last_error": self.tasks.last_error or self.client.last_error or "",
                "allow_management_ops": self.management_allowed(),
                "tools_count": len(all_tools),
                "plugin_tools_count": plugin_tools,
                "mcp_tools_count": len(mcp_tools),
                "mcp_servers_count": len(servers),
                "skills_count": skills_count,
                "has_active_event": self.plugin.has_active_event(),
                "python_executable": sys.executable,
            }
        )

    # ------------------------------------------------------------------
    # IM 回发
    # ------------------------------------------------------------------
    async def _handle_im_send(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        body = await self._read_json(request)
        umo = str(body.get("umo") or "").strip()
        text = body.get("text")
        if not umo:
            return web.json_response({"status": "error", "error": "umo 不能为空。"}, status=400)
        if text is not None and not isinstance(text, str):
            return web.json_response(
                {"status": "error", "error": "text 必须是字符串。"}, status=400
            )
        sync_context = body.get("sync_context", True)
        if not isinstance(sync_context, bool):
            return web.json_response(
                {"status": "error", "error": "sync_context 必须是布尔值。"}, status=400
            )
        urgent = body.get("urgent", False)
        if not isinstance(urgent, bool):
            return web.json_response(
                {"status": "error", "error": "urgent 必须是布尔值。"}, status=400
            )
        raw_mode = body.get("delivery_mode", "direct")
        if raw_mode is None:
            raw_mode = "direct"
        if not isinstance(raw_mode, str):
            return web.json_response(
                {"status": "error", "error": "delivery_mode 必须是字符串。"}, status=400
            )
        mode_text = raw_mode.strip().lower()
        if mode_text not in VALID_DELIVERY_MODES:
            return web.json_response(
                {
                    "status": "error",
                    "error": (
                        "delivery_mode 只能是 relay / direct / silent："
                        "relay=先私信唤醒宿主主代理转述，direct=直接发原文，"
                        "silent=只写对话上下文不发消息。"
                    ),
                },
                status=400,
            )
        sender_name = body.get("sender_name", "")
        if sender_name is None:
            sender_name = ""
        if not isinstance(sender_name, str):
            return web.json_response(
                {"status": "error", "error": "sender_name 必须是字符串。"}, status=400
            )
        relay_hint = body.get("relay_hint", "")
        if relay_hint is None:
            relay_hint = ""
        if not isinstance(relay_hint, str):
            return web.json_response(
                {"status": "error", "error": "relay_hint 必须是字符串。"}, status=400
            )

        media: dict[str, list[str]] = {"images": [], "files": [], "records": []}
        invalid: list[str] = []
        for key in media:
            raw = body.get(key) or []
            if not isinstance(raw, list) or not all(isinstance(item, str) for item in raw):
                return web.json_response(
                    {"status": "error", "error": f"{key} 必须是字符串数组。"}, status=400
                )
            for item in raw:
                item = item.strip()
                if not item:
                    continue
                path = Path(item)
                if not path.is_file():
                    invalid.append(item)
                    continue
                media[key].append(str(path))
        if invalid:
            return web.json_response(
                {
                    "status": "error",
                    "error": "以下本地文件不存在或不可读：" + "、".join(invalid[:5]),
                },
                status=400,
            )
        total_media = sum(len(v) for v in media.values())
        if total_media > MAX_MEDIA_FILES:
            return web.json_response(
                {"status": "error", "error": f"附件最多 {MAX_MEDIA_FILES} 个。"}, status=400
            )
        if not (text or "").strip() and total_media == 0:
            return web.json_response(
                {"status": "error", "error": "text 与附件不能同时为空。"}, status=400
            )

        started = time.perf_counter()
        try:
            result = await self.tasks.push_media(
                umo,
                text=text or "",
                images=media["images"],
                files=media["files"],
                records=media["records"],
                sync_context=sync_context,
                delivery_mode=mode_text,
                sender_name=sender_name.strip(),
                relay_hint=relay_hint.strip(),
                urgent=urgent,
                # HTTP 调用方多为智能体脚本，不能被会话租约卡住，忙就后台排队
                defer_if_busy=mode_text == "relay",
            )
        except Exception as exc:  # noqa: BLE001
            audit_log(
                "im.send",
                target=umo,
                params=body,
                status="error",
                elapsed_ms=(time.perf_counter() - started) * 1000,
            )
            return web.json_response(
                {"status": "error", "umo": umo, "error": str(exc)}, status=500
            )

        ok = bool(
            result.get("deferred")
            or result.get("relayed")
            or result.get("silent")
            or result["sent_chunks"] > 0
            or result["sent_media"] > 0
        )
        audit_log(
            "im.send",
            target=umo,
            params=body,
            status="ok" if ok else "error",
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
        resp_body: dict[str, Any] = {
            "status": "ok" if ok else "error",
            "umo": umo,
            "delivery_mode": result.get("delivery_mode", mode_text),
            "deferred": bool(result.get("deferred", False)),
            "relayed": bool(result.get("relayed", False)),
            "silent": bool(result.get("silent", False)),
            "fallback_used": bool(result.get("fallback_used", False)),
            "quiet_degraded": bool(result.get("quiet_degraded", False)),
            "synced": bool(result.get("synced", False)),
            "sent_chunks": result["sent_chunks"],
            "sent_media": result["sent_media"],
            "failed_chunks": result["failed_chunks"],
        }
        err_msg = str(result.get("error") or "").strip()
        if not ok or err_msg:
            resp_body["error"] = err_msg or "投递未发出"
        return web.json_response(
            resp_body,
            status=200 if ok else 502,
        )

    # ------------------------------------------------------------------
    # 宿主同步群聊直连（v1.7.2）
    # ------------------------------------------------------------------
    async def _handle_host_chat(self, request: web.Request) -> web.Response:
        """同步请宿主主代理按真实人格与记忆回复一条 OpenBot 群聊消息，不发 IM。"""
        if not self._check_auth(request):
            return self._unauthorized()
        body = await self._read_json(request)
        umo = str(body.get("umo") or "").strip()
        message = body.get("message")
        if not umo:
            return web.json_response(
                {"status": "error", "error": "umo 不能为空。"}, status=400
            )
        if not isinstance(message, str) or not message.strip():
            return web.json_response(
                {"status": "error", "error": "message 必须是非空字符串。"},
                status=400,
            )

        channel_name = body.get("channel_name", "")
        if channel_name is None:
            channel_name = ""
        if not isinstance(channel_name, str):
            return web.json_response(
                {"status": "error", "error": "channel_name 必须是字符串。"},
                status=400,
            )

        sender_name = body.get("sender_name", "")
        if sender_name is None:
            sender_name = ""
        if not isinstance(sender_name, str):
            return web.json_response(
                {"status": "error", "error": "sender_name 必须是字符串。"},
                status=400,
            )

        recent_context = body.get("recent_context", "")
        if recent_context is None:
            recent_context = ""
        if not isinstance(recent_context, str):
            return web.json_response(
                {"status": "error", "error": "recent_context 必须是字符串。"},
                status=400,
            )

        allow_tools = body.get("allow_tools", False)
        if not isinstance(allow_tools, bool):
            return web.json_response(
                {"status": "error", "error": "allow_tools 必须是布尔值。"},
                status=400,
            )

        persist_history = body.get("persist_history", False)
        if not isinstance(persist_history, bool):
            return web.json_response(
                {"status": "error", "error": "persist_history 必须是布尔值。"},
                status=400,
            )

        relay = getattr(self.plugin, "relay", None)
        ask_fn = getattr(relay, "ask", None)
        if not callable(ask_fn):
            return web.json_response(
                {"status": "error", "error": "当前桥接插件未启用宿主同步对话能力。"},
                status=501,
            )

        started = time.perf_counter()
        try:
            outcome = await ask_fn(
                umo,
                message.strip(),
                channel_name=channel_name.strip(),
                sender_name=sender_name.strip(),
                recent_context=recent_context.strip(),
                allow_tools=allow_tools,
                persist_history=persist_history,
            )
        except Exception as exc:  # noqa: BLE001
            audit_log(
                "host.chat",
                target=umo,
                params=body,
                status="error",
                elapsed_ms=(time.perf_counter() - started) * 1000,
            )
            return web.json_response(
                {"status": "error", "umo": umo, "error": str(exc)}, status=500
            )

        ok = bool(getattr(outcome, "ok", False))
        busy = bool(getattr(outcome, "busy", False))
        audit_log(
            "host.chat",
            target=umo,
            params=body,
            status="ok" if ok else "error",
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
        if not ok:
            return web.json_response(
                {
                    "status": "error",
                    "umo": umo,
                    "busy": busy,
                    "error": str(getattr(outcome, "error", "") or "宿主回复失败"),
                },
                status=503 if busy else 502,
            )

        return web.json_response(
            {
                "status": "ok",
                "umo": umo,
                "reply": str(getattr(outcome, "reply", "") or ""),
                "chars": int(getattr(outcome, "characters", 0) or 0),
                "persisted": bool(getattr(outcome, "persisted", False)),
                "silent": bool(getattr(outcome, "silent", False)),
            },
            status=200,
        )

    # ------------------------------------------------------------------
    # 任务进度心跳（v1.7.0）
    # ------------------------------------------------------------------
    async def _handle_task_progress(self, request: web.Request) -> web.Response:
        """更新在途任务的进度；默认只落盘，不发 QQ。"""
        if not self._check_auth(request):
            return self._unauthorized()
        if not (
            as_bool(self._cfg("callback", "progress_enabled", True), True)
            and as_bool(self._cfg("progress", "enable_progress", True), True)
        ):
            return web.json_response(
                {"status": "error", "error": "进度心跳接口已在插件配置中关闭。"},
                status=404,
            )
        token = str(request.match_info.get("task_id") or "").strip()
        if not token:
            return web.json_response(
                {"status": "error", "error": "task_id 不能为空。"}, status=400
            )
        body = await self._read_json(request)

        stage = body.get("stage")
        if not isinstance(stage, str) or not stage.strip():
            return web.json_response(
                {"status": "error", "error": "stage 必须是非空字符串。"}, status=400
            )
        detail = body.get("detail", "")
        if detail is None:
            detail = ""
        if not isinstance(detail, str):
            return web.json_response(
                {"status": "error", "error": "detail 必须是字符串。"}, status=400
            )
        percent = body.get("percent")
        if percent is not None:
            if isinstance(percent, bool) or not isinstance(percent, int):
                return web.json_response(
                    {"status": "error", "error": "percent 必须是 0~100 的整数。"},
                    status=400,
                )
            if percent < 0 or percent > 100:
                return web.json_response(
                    {"status": "error", "error": "percent 必须是 0~100 的整数。"},
                    status=400,
                )
        notify = body.get("notify", False)
        if not isinstance(notify, bool):
            return web.json_response(
                {"status": "error", "error": "notify 必须是布尔值。"}, status=400
            )

        record = self.tasks.find_global(token)
        if record is None:
            return web.json_response(
                {"status": "error", "error": f"未找到任务：{token}"}, status=404
            )
        if not record.is_active:
            # 已终态：不覆盖，安全返回，避免竞态报错
            return web.json_response(
                {
                    "status": "ok",
                    "already_finished": True,
                    "short_id": record.short_id,
                    "task_status": record.status,
                    "progress": record.progress,
                }
            )

        started = time.perf_counter()
        try:
            updated = await self.tasks.update_progress(
                record,
                stage.strip(),
                detail.strip(),
                percent,
            )
        except ValueError as exc:
            return web.json_response({"status": "error", "error": str(exc)}, status=400)
        except Exception as exc:  # noqa: BLE001
            audit_log(
                "task.progress",
                target=record.short_id,
                params=body,
                status="error",
                elapsed_ms=(time.perf_counter() - started) * 1000,
            )
            return web.json_response(
                {"status": "error", "short_id": record.short_id, "error": str(exc)},
                status=500,
            )

        notified = False
        if notify:
            try:
                notified = bool(await self.tasks.notify_progress(record))
            except Exception as exc:  # noqa: BLE001
                bridge_log(
                    "warning",
                    "progress notify failed",
                    short_id=record.short_id,
                    error=str(exc),
                )
        audit_log(
            "task.progress",
            target=record.short_id,
            params=body,
            status="ok",
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
        return web.json_response(
            {
                "status": "ok",
                "short_id": record.short_id,
                "task_status": record.status,
                "progress": updated["progress"],
                "updated_at": updated["updated_at"],
                "notified": notified,
            }
        )

    # ------------------------------------------------------------------
    # 工具
    # ------------------------------------------------------------------
    async def _handle_list_tools(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        kind = str(request.query.get("kind") or "all").strip().lower()
        items = [self.plugin._serialize_tool(tool) for tool in self.plugin._get_exposed_tools(kind)]
        return web.json_response({"status": "ok", "tools": items})

    async def _handle_call_tool(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        tool_name = str(request.match_info.get("name") or "").strip()
        if self.plugin._is_tool_blocked(tool_name):
            return web.json_response(
                {
                    "status": "error",
                    "error": f"工具 {tool_name} 已被屏蔽（防止子代理循环调用）。",
                },
                status=403,
            )
        body = await self._read_json(request)
        arguments = body.get("arguments") or {}
        if not isinstance(arguments, dict):
            return web.json_response(
                {"status": "error", "error": "arguments 必须是 JSON 对象。"}, status=400
            )

        target = None
        for tool in self.plugin._get_exposed_tools():
            if str(getattr(tool, "name", "")) == tool_name:
                target = tool
                break
        if target is None:
            available = [str(getattr(tool, "name", "")) for tool in self.plugin._get_exposed_tools()]
            return web.json_response(
                {
                    "status": "error",
                    "error": f"未找到已激活的 AstrBot 工具：{tool_name}。可用：{', '.join(available[:30])}",
                },
                status=404,
            )

        event = self._resolve_event(body)
        started = time.perf_counter()
        try:
            output = await self._invoke_with_timeout(target, arguments, event)
        except asyncio.TimeoutError:
            audit_log("tool.call", target=tool_name, params=arguments, status="timeout")
            return web.json_response(
                {"status": "error", "tool": tool_name, "error": "工具执行超时。"}, status=504
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 反向调用工具 %s 失败：%s", tool_name, exc)
            audit_log("tool.call", target=tool_name, params=arguments, status="error")
            return web.json_response(
                {"status": "error", "tool": tool_name, "error": str(exc)}, status=500
            )
        audit_log(
            "tool.call",
            target=tool_name,
            params=arguments,
            status="ok",
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
        return web.json_response({"status": "ok", "tool": tool_name, "result": output})

    # ------------------------------------------------------------------
    # MCP
    # ------------------------------------------------------------------
    async def _handle_list_mcp_servers(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        return web.json_response(
            {"status": "ok", "servers": self.plugin._build_mcp_servers_summary()}
        )

    async def _handle_call_mcp_tool(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        server_name = str(request.match_info.get("server") or "").strip()
        tool_name = str(request.match_info.get("tool") or "").strip()
        if not server_name or not tool_name:
            return web.json_response(
                {"status": "error", "error": "server 和 tool 均不能为空。"}, status=400
            )
        body = await self._read_json(request)
        arguments = body.get("arguments") or {}
        if not isinstance(arguments, dict):
            return web.json_response(
                {"status": "error", "error": "arguments 必须是 JSON 对象。"}, status=400
            )

        target = None
        available_for_server: list[str] = []
        for tool in self.plugin._get_exposed_tools("mcp"):
            if str(getattr(tool, "mcp_server_name", "") or "") != server_name:
                continue
            orig_name = str(getattr(getattr(tool, "mcp_tool", None), "name", "") or "")
            full_name = str(getattr(tool, "name", "") or "")
            available_for_server.append(orig_name or full_name)
            if tool_name in (orig_name, full_name):
                target = tool
                break

        if target is None:
            return web.json_response(
                {
                    "status": "error",
                    "error": (
                        f"在 AstrBot MCP 服务 {server_name} 中未找到已激活工具 {tool_name}。"
                        + (
                            f"该服务当前可用工具：{', '.join(available_for_server[:30])}"
                            if available_for_server
                            else "该服务未连接或无可用工具。"
                        )
                    ),
                },
                status=404,
            )

        event = self._resolve_event(body)
        started = time.perf_counter()
        try:
            output = await self._invoke_with_timeout(target, arguments, event)
        except asyncio.TimeoutError:
            audit_log("mcp.call", target=f"{server_name}/{tool_name}", params=arguments, status="timeout")
            return web.json_response(
                {"status": "error", "server": server_name, "tool": tool_name, "error": "工具执行超时。"},
                status=504,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "[openbot-bridge] 反向调用 MCP 工具 %s/%s 失败：%s",
                server_name,
                tool_name,
                exc,
            )
            audit_log("mcp.call", target=f"{server_name}/{tool_name}", params=arguments, status="error")
            return web.json_response(
                {"status": "error", "server": server_name, "tool": tool_name, "error": str(exc)},
                status=500,
            )
        audit_log(
            "mcp.call",
            target=f"{server_name}/{tool_name}",
            params=arguments,
            status="ok",
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
        return web.json_response(
            {
                "status": "ok",
                "server": server_name,
                "tool": str(getattr(getattr(target, "mcp_tool", None), "name", "") or tool_name),
                "full_name": str(getattr(target, "name", "")),
                "result": output,
            }
        )

    async def _handle_manage_mcp_server(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        mgr = self.plugin._get_tool_manager()
        if mgr is None:
            return web.json_response(
                {"status": "error", "error": "AstrBot FunctionToolManager 不可用。"},
                status=500,
            )
        server_name = str(request.match_info.get("server") or "").strip()
        if not server_name:
            return web.json_response(
                {"status": "error", "error": "server 不能为空。"}, status=400
            )
        body = await self._read_json(request)
        action = str(body.get("action") or "").strip().lower()
        if action not in ("test", "enable", "disable", "reload", "save", "delete"):
            return web.json_response(
                {
                    "status": "error",
                    "error": "不支持的 action，可选：test / enable / disable / reload / save / delete。",
                },
                status=400,
            )
        # 所有动作（包括 test）都会真实启动 stdio 进程或发起外连，一律受管理开关约束
        if not self.management_allowed():
            audit_log(
                f"mcp.{action or 'unknown'}",
                target=server_name,
                params=body,
                status="blocked",
            )
            return self._management_blocked()

        cfg_doc = mgr.load_mcp_config()
        if not isinstance(cfg_doc, dict):
            cfg_doc = {"mcpServers": {}}
        servers = cfg_doc.setdefault("mcpServers", {})

        started = time.perf_counter()
        status = "ok"
        try:
            if action == "test":
                cfg_to_test = body.get("config")
                if cfg_to_test is None:
                    cfg_to_test = servers.get(server_name)
                if not isinstance(cfg_to_test, dict):
                    return web.json_response(
                        {"status": "error", "error": f"未找到 MCP 服务配置：{server_name}"},
                        status=404,
                    )
                if self.plugin._is_self_mcp_config(cfg_to_test):
                    return web.json_response(
                        {
                            "status": "error",
                            "error": "禁止把 astrbot_mcp_server 自身注册回 AstrBot（防循环）。",
                        },
                        status=403,
                    )
                tools = await mgr.test_mcp_server_connection(cfg_to_test)
                return web.json_response(
                    {"status": "ok", "server": server_name, "action": "test", "tools": tools}
                )

            if action == "save":
                new_cfg = body.get("config")
                if not isinstance(new_cfg, dict) or not new_cfg:
                    return web.json_response(
                        {"status": "error", "error": "save 操作必须提供非空 config 对象。"},
                        status=400,
                    )
                if self.plugin._is_self_mcp_config(new_cfg):
                    return web.json_response(
                        {
                            "status": "error",
                            "error": "禁止把 astrbot_mcp_server 自身注册回 AstrBot（防循环）。",
                        },
                        status=403,
                    )
                merged = dict(new_cfg)
                merged.setdefault("active", True)
                merged["active"] = as_bool(merged.get("active", True), True)
                servers[server_name] = merged
                mgr.save_mcp_config(cfg_doc)
                if server_name in getattr(mgr, "mcp_server_runtime_view", {}):
                    await mgr.disable_mcp_server(server_name)
                if merged["active"]:
                    await mgr.enable_mcp_server(server_name, merged)
                return web.json_response(
                    {
                        "status": "ok",
                        "server": server_name,
                        "action": "save",
                        "active": merged["active"],
                        "transport": self.plugin._safe_mcp_transport(merged),
                    }
                )

            if action == "delete":
                if server_name in getattr(mgr, "mcp_server_runtime_view", {}):
                    await mgr.disable_mcp_server(server_name)
                existed = server_name in servers
                servers.pop(server_name, None)
                mgr.save_mcp_config(cfg_doc)
                return web.json_response(
                    {"status": "ok", "server": server_name, "action": "delete", "existed": existed}
                )

            server_cfg = servers.get(server_name)
            if action in ("enable", "reload") and isinstance(server_cfg, dict):
                # 禁止把本插件自己的 MCP 服务再启回来，否则会和桥接形成循环
                if self.plugin._is_self_mcp_config(server_cfg):
                    return web.json_response(
                        {
                            "status": "error",
                            "error": "拒绝启用 astrbot_mcp_server 自身（防循环）。",
                        },
                        status=403,
                    )
            if not isinstance(server_cfg, dict):
                return web.json_response(
                    {"status": "error", "error": f"未找到已配置的 MCP 服务：{server_name}"},
                    status=404,
                )

            if action == "disable":
                if server_name in getattr(mgr, "mcp_server_runtime_view", {}):
                    await mgr.disable_mcp_server(server_name)
                server_cfg["active"] = False
                mgr.save_mcp_config(cfg_doc)
                return web.json_response(
                    {"status": "ok", "server": server_name, "action": "disable"}
                )

            if action == "enable":
                server_cfg["active"] = True
                mgr.save_mcp_config(cfg_doc)
                if server_name not in getattr(mgr, "mcp_server_runtime_view", {}):
                    await mgr.enable_mcp_server(server_name, server_cfg)
                return web.json_response(
                    {"status": "ok", "server": server_name, "action": "enable"}
                )

            if action == "reload":
                if server_name in getattr(mgr, "mcp_server_runtime_view", {}):
                    await mgr.disable_mcp_server(server_name)
                server_cfg["active"] = True
                mgr.save_mcp_config(cfg_doc)
                await mgr.enable_mcp_server(server_name, server_cfg)
                return web.json_response(
                    {"status": "ok", "server": server_name, "action": "reload"}
                )
        except Exception as exc:  # noqa: BLE001
            status = "error"
            logger.warning(
                "[openbot-bridge] 管理 MCP 服务 %s (%s) 失败：%s",
                server_name,
                action,
                exc,
            )
            return web.json_response(
                {"status": "error", "server": server_name, "action": action, "error": str(exc)},
                status=500,
            )
        finally:
            audit_log(
                f"mcp.{action}",
                target=server_name,
                params=body,
                status=status,
                elapsed_ms=(time.perf_counter() - started) * 1000,
            )
        return web.json_response({"status": "error", "error": "未知操作"}, status=400)

    # ------------------------------------------------------------------
    # Skills
    # ------------------------------------------------------------------
    async def _handle_list_skills(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        sm = self.plugin._get_skill_manager()
        if sm is None:
            return web.json_response(
                {"status": "error", "error": "AstrBot SkillManager 不可用。"}, status=500
            )
        active_only = str(request.query.get("active_only") or "").strip().lower() in (
            "1",
            "true",
            "yes",
        )
        skills = sm.list_skills(
            active_only=active_only, runtime="local", include_same_names=False
        )
        return web.json_response(
            {
                "status": "ok",
                "skills_root": (
                    str(get_astrbot_skills_path())
                    if callable(get_astrbot_skills_path)
                    else ""
                ),
                "python_executable": sys.executable,
                "skills": [self.plugin._serialize_skill(skill) for skill in skills],
            }
        )

    @staticmethod
    def _skill_dir(skill: Any) -> Path:
        path = Path(str(getattr(skill, "path", "") or ""))
        return path.parent if path.name.lower() == "skill.md" else path

    async def _handle_read_skill_file(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        name = str(request.match_info.get("name") or "").strip()
        rel_path = str(request.query.get("path") or "SKILL.md").strip() or "SKILL.md"
        skill = self.plugin._find_skill_info(name)
        if skill is None:
            return web.json_response(
                {"status": "error", "error": f"未找到 AstrBot 技能：{name}"}, status=404
            )
        skill_dir = self._skill_dir(skill)
        try:
            target = self.plugin._resolve_skill_path(skill_dir, rel_path)
        except ValueError as exc:
            return web.json_response({"status": "error", "error": str(exc)}, status=400)
        if not target.exists() or not target.is_file():
            return web.json_response(
                {
                    "status": "error",
                    "error": f"技能 {name} 中不存在文件：{rel_path}",
                    "files": self.plugin._list_skill_rel_files(skill_dir),
                },
                status=404,
            )
        if target.stat().st_size > MAX_TEXT_FILE_BYTES:
            return web.json_response(
                {"status": "error", "error": "文件超过 512 KB 限制，请直接本地读取。"},
                status=400,
            )
        content = target.read_text(encoding="utf-8", errors="replace")
        return web.json_response(
            {
                "status": "ok",
                "skill": self.plugin._serialize_skill(skill),
                "relative_path": target.relative_to(skill_dir.resolve()).as_posix(),
                "path": str(target),
                "python_executable": sys.executable,
                "content": content,
            }
        )

    async def _handle_create_skill(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        if not self.management_allowed():
            return self._management_blocked()
        sm = self.plugin._get_skill_manager()
        if sm is None or not callable(get_astrbot_skills_path):
            return web.json_response(
                {"status": "error", "error": "AstrBot SkillManager 不可用。"}, status=500
            )
        body = await self._read_json(request)
        if not body:
            return web.json_response(
                {"status": "error", "error": "请求体必须为 JSON 对象。"}, status=400
            )

        name = str(body.get("name") or "").strip()
        description = str(body.get("description") or "").strip()
        instructions = str(body.get("instructions") or "").strip()
        overwrite = _strict_bool(body.get("overwrite", False))
        if overwrite is None:
            return web.json_response(
                {"status": "error", "error": "overwrite 必须是布尔值（true/false）。"},
                status=400,
            )
        activate = _strict_bool(body.get("activate", True))
        if activate is None:
            return web.json_response(
                {"status": "error", "error": "activate 必须是布尔值（true/false）。"},
                status=400,
            )
        extra_files = body.get("files") or {}

        if not self.plugin._is_valid_skill_name(name):
            return web.json_response(
                {
                    "status": "error",
                    "error": "技能名称不合法：仅允许字母、数字、点、下划线和连字符（长度 1-64，且以字母或数字开头）。",
                },
                status=400,
            )
        if not instructions and not description:
            return web.json_response(
                {"status": "error", "error": "description 和 instructions 不能同时为空。"},
                status=400,
            )
        if not isinstance(extra_files, dict):
            return web.json_response(
                {"status": "error", "error": "files 必须是 {相对路径: 文本内容} 对象。"},
                status=400,
            )

        existing = self.plugin._find_skill_info(name)
        if existing is not None:
            if getattr(existing, "readonly", False) or getattr(existing, "source_type", "") == "plugin":
                return web.json_response(
                    {"status": "error", "error": f"技能 {name} 是内置或插件只读技能，不能覆盖。"},
                    status=403,
                )
            if not overwrite:
                return web.json_response(
                    {
                        "status": "error",
                        "error": f"本地技能 {name} 已存在；如需覆盖请传 overwrite=true。",
                    },
                    status=409,
                )

        skills_root = Path(get_astrbot_skills_path()).resolve()
        skill_dir = (skills_root / name).resolve()
        try:
            skill_dir.relative_to(skills_root)
        except ValueError:
            return web.json_response({"status": "error", "error": "非法技能目录路径。"}, status=400)

        validated_files: list[tuple[Path, str]] = []
        for rel, content in extra_files.items():
            if not isinstance(rel, str) or not isinstance(content, str):
                return web.json_response(
                    {"status": "error", "error": "files 的键和值必须均为字符串。"},
                    status=400,
                )
            if len(content.encode("utf-8")) > MAX_TEXT_FILE_BYTES:
                return web.json_response(
                    {"status": "error", "error": f"附属文件 {rel} 超过 512 KB 上限。"},
                    status=400,
                )
            try:
                target = self.plugin._resolve_skill_path(skill_dir, rel)
            except ValueError as exc:
                return web.json_response({"status": "error", "error": str(exc)}, status=400)
            validated_files.append((target, content))

        if existing is not None and overwrite:
            backup = self._archive_skill(name, skill_dir)
            if backup is None and skill_dir.exists():
                # 备份失败还继续写 = 原技能永久丢失，必须 fail closed
                return web.json_response(
                    {
                        "status": "error",
                        "error": f"备份技能 {name} 失败，已中止覆盖（原技能未改动）。",
                    },
                    status=500,
                )
        skill_dir.mkdir(parents=True, exist_ok=True)
        skill_md_content = self.plugin._build_skill_markdown(name, description, instructions)
        (skill_dir / "SKILL.md").write_text(skill_md_content, encoding="utf-8")
        for target, content in validated_files:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")

        try:
            sm.set_skill_active(name, activate)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[openbot-bridge] 设置技能 %s 启用状态失败：%s", name, exc)

        audit_log("skill.create", target=name, params={"name": name, "overwrite": overwrite})
        verified = self.plugin._find_skill_info(name)
        return web.json_response(
            {
                "status": "ok",
                "skill": (
                    self.plugin._serialize_skill(verified)
                    if verified is not None
                    else {
                        "name": name,
                        "path": str(skill_dir / "SKILL.md"),
                        "dir": str(skill_dir),
                        "active": activate,
                        "files": self.plugin._list_skill_rel_files(skill_dir),
                    }
                ),
            }
        )

    @staticmethod
    def _archive_skill(name: str, skill_dir: Path) -> Path | None:
        """把技能目录复制到 backups/skills/<name>_<ts>/，覆盖和删除前留底。"""
        if not skill_dir.exists():
            return None
        stamp = time.strftime("%Y%m%d%H%M%S")
        target = backups_dir() / "skills" / f"{name}_{stamp}"
        try:
            shutil.copytree(skill_dir, target, dirs_exist_ok=True)
            return target
        except OSError as exc:
            logger.warning("[openbot-bridge] 备份技能 %s 失败：%s", name, exc)
            return None

    async def _handle_manage_skill(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        if not self.management_allowed():
            return self._management_blocked()
        sm = self.plugin._get_skill_manager()
        if sm is None:
            return web.json_response(
                {"status": "error", "error": "AstrBot SkillManager 不可用。"}, status=500
            )
        name = str(request.match_info.get("name") or "").strip()
        body = await self._read_json(request)
        action = str(body.get("action") or "").strip().lower()
        if action not in ("enable", "disable", "write_file", "delete"):
            return web.json_response(
                {
                    "status": "error",
                    "error": "不支持的 action，可选：enable / disable / write_file / delete。",
                },
                status=400,
            )
        skill = self.plugin._find_skill_info(name)
        if skill is None:
            return web.json_response(
                {"status": "error", "error": f"未找到 AstrBot 技能：{name}"}, status=404
            )
        skill_dir = self._skill_dir(skill)
        try:
            if action in ("enable", "disable"):
                sm.set_skill_active(name, action == "enable")
                updated = self.plugin._find_skill_info(name)
                audit_log(f"skill.{action}", target=name, params=body)
                return web.json_response(
                    {
                        "status": "ok",
                        "action": action,
                        "skill": (
                            self.plugin._serialize_skill(updated) if updated else {"name": name}
                        ),
                    }
                )
            if getattr(skill, "readonly", False) or getattr(skill, "source_type", "") == "plugin":
                return web.json_response(
                    {"status": "error", "error": f"技能 {name} 为内置或插件只读技能，不允许修改或删除。"},
                    status=403,
                )
            if action == "delete":
                confirm = _strict_bool(body.get("confirm"))
                if as_bool(self._cfg("callback", "require_delete_confirm", True), True) and (
                    confirm is not True
                ):
                    return web.json_response(
                        {
                            "status": "error",
                            "error": "删除技能需要显式传 confirm=true（会先备份到 plugin_data/backups/skills）。",
                        },
                        status=400,
                    )
                backup = self._archive_skill(name, skill_dir)
                if backup is None and skill_dir.exists():
                    # 备份失败还继续删 = 技能永久丢失，必须 fail closed
                    return web.json_response(
                        {
                            "status": "error",
                            "error": f"备份技能 {name} 失败，已中止删除（原技能未改动）。",
                        },
                        status=500,
                    )
                sm.delete_skill(name)
                audit_log("skill.delete", target=name, params=body)
                return web.json_response(
                    {
                        "status": "ok",
                        "action": "delete",
                        "name": name,
                        "backup": str(backup) if backup else "",
                    }
                )
            if action == "write_file":
                rel_path = str(body.get("relative_path") or "").strip()
                content = body.get("content")
                if not rel_path or not isinstance(content, str):
                    return web.json_response(
                        {"status": "error", "error": "write_file 需要 relative_path 与字符串 content。"},
                        status=400,
                    )
                if len(content.encode("utf-8")) > MAX_TEXT_FILE_BYTES:
                    return web.json_response(
                        {"status": "error", "error": "文件内容超过 512 KB 上限。"},
                        status=400,
                    )
                target = self.plugin._resolve_skill_path(skill_dir, rel_path)
                if target.exists() and target.is_file():
                    try:
                        shutil.copy2(target, target.with_name(target.name + ".bak"))
                    except OSError as exc:
                        # 备份失败还继续写 = 原文件永久丢失，必须 fail closed
                        logger.warning("[openbot-bridge] 备份 %s 失败：%s", target, exc)
                        return web.json_response(
                            {
                                "status": "error",
                                "error": f"备份 {rel_path} 失败，已中止写入（原文件未改动）。",
                            },
                            status=500,
                        )
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
                audit_log("skill.write_file", target=f"{name}/{rel_path}", params=body)
                updated = self.plugin._find_skill_info(name)
                return web.json_response(
                    {
                        "status": "ok",
                        "action": "write_file",
                        "path": str(target),
                        "skill": (
                            self.plugin._serialize_skill(updated) if updated else {"name": name}
                        ),
                    }
                )
        except ValueError as exc:
            return web.json_response({"status": "error", "error": str(exc)}, status=400)
        except Exception as exc:  # noqa: BLE001
            return web.json_response(
                {"status": "error", "name": name, "action": action, "error": str(exc)},
                status=500,
            )
        return web.json_response({"status": "error", "error": "未知操作"}, status=400)

    async def _handle_run_skill_script(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return self._unauthorized()
        if not self.management_allowed():
            return self._management_blocked()
        name = str(request.match_info.get("name") or "").strip()
        skill = self.plugin._find_skill_info(name)
        if skill is None:
            return web.json_response(
                {"status": "error", "error": f"未找到 AstrBot 技能：{name}"}, status=404
            )
        body = await self._read_json(request)

        raw_script = str(body.get("script_path") or "").strip().replace("\\", "/").lstrip("/")
        if not raw_script:
            return web.json_response(
                {"status": "error", "error": "script_path 不能为空（例如 scripts/audio_duration.py）。"},
                status=400,
            )
        if not raw_script.startswith("scripts/"):
            raw_script = f"scripts/{raw_script}"

        args = body.get("args") or []
        if not isinstance(args, list) or len(args) > 32 or not all(isinstance(item, str) for item in args):
            return web.json_response(
                {"status": "error", "error": "args 必须是字符串数组（最多 32 项）。"},
                status=400,
            )
        raw_timeout = body.get("timeout_seconds", 60.0)
        try:
            timeout_s = float(raw_timeout if raw_timeout is not None else 60.0)
        except (TypeError, ValueError):
            return web.json_response(
                {"status": "error", "error": "timeout_seconds 必须是数字。"}, status=400
            )
        timeout_s = max(5.0, min(180.0, timeout_s))

        skill_dir = self._skill_dir(skill)
        scripts_root = (skill_dir / "scripts").resolve()
        try:
            target = self.plugin._resolve_skill_path(skill_dir, raw_script)
            target.relative_to(scripts_root)
        except ValueError:
            return web.json_response(
                {"status": "error", "error": "安全限制：仅允许运行该技能 scripts/ 目录内的 Python 脚本。"},
                status=403,
            )
        if not target.exists() or not target.is_file():
            return web.json_response(
                {
                    "status": "error",
                    "error": f"技能 {name} 中不存在脚本：{raw_script}",
                    "files": self.plugin._list_skill_rel_files(skill_dir),
                },
                status=404,
            )
        if target.suffix.lower() != ".py":
            return web.json_response(
                {"status": "error", "error": "仅支持通过此回调执行 .py 技能脚本。"},
                status=400,
            )

        semaphore = self._script_sem or asyncio.Semaphore(1)
        started = time.perf_counter()
        async with semaphore:
            spawn_kwargs: dict[str, Any] = {}
            if os.name != "nt":
                # 新进程组：超时时才能连同脚本拉起的子进程一起杀掉
                spawn_kwargs["start_new_session"] = True
            try:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    str(target),
                    *args,
                    cwd=str(skill_dir),
                    env=safe_subprocess_env(),
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    **spawn_kwargs,
                )
            except Exception as exc:  # noqa: BLE001
                audit_log("skill.run_script", target=f"{name}/{raw_script}", params=body, status="error")
                return web.json_response(
                    {"status": "error", "script": raw_script, "error": str(exc)}, status=500
                )

            try:
                stdout_b, stderr_b, overflow = await asyncio.wait_for(
                    _communicate_capped(proc), timeout=timeout_s
                )
            except asyncio.TimeoutError:
                await _kill_process_tree(proc)
                try:
                    await asyncio.wait_for(proc.wait(), timeout=5)
                except Exception:  # noqa: BLE001
                    pass
                _close_process_pipes(proc)
                audit_log(
                    "skill.run_script",
                    target=f"{name}/{raw_script}",
                    params=body,
                    status="timeout",
                    elapsed_ms=(time.perf_counter() - started) * 1000,
                )
                return web.json_response(
                    {"status": "error", "error": f"技能脚本执行超过 {int(timeout_s)} 秒已超时终止。"},
                    status=504,
                )
            except BaseException:
                # 客户端断开/任务取消：子进程不能残留（清理本身不能再抛）
                try:
                    await _kill_process_tree(proc)
                    await asyncio.wait_for(proc.wait(), timeout=5)
                    _close_process_pipes(proc)
                except BaseException:  # noqa: BLE001
                    pass
                raise

            if overflow:
                audit_log(
                    "skill.run_script",
                    target=f"{name}/{raw_script}",
                    params=body,
                    status="output_overflow",
                    elapsed_ms=(time.perf_counter() - started) * 1000,
                )
                return web.json_response(
                    {
                        "status": "error",
                        "script": raw_script,
                        "error": (
                            f"技能脚本输出超过 {MAX_SCRIPT_OUTPUT_BYTES // (1024 * 1024)} MB "
                            "上限，已终止。"
                        ),
                    },
                    status=413,
                )

        stdout_s = stdout_b.decode("utf-8", errors="replace")[:16000]
        stderr_s = stderr_b.decode("utf-8", errors="replace")[:8000]
        ok = proc.returncode == 0
        audit_log(
            "skill.run_script",
            target=f"{name}/{raw_script}",
            params=body,
            status="ok" if ok else "error",
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
        return web.json_response(
            {
                "status": "ok" if ok else "error",
                "returncode": proc.returncode,
                "script": raw_script,
                "stdout": stdout_s,
                "stderr": stderr_s,
            },
            status=200 if ok else 500,
        )
