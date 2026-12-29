"""Local stdio MCP server bridging OpenBot agents to AstrBot plugins, skills, MCPs & commands.

Scheme 1 (Tool / Skill / MCP Callback Bridge, 127.0.0.1, bypasses AstrBot main LLM):
  - astrbot_list_tools: List active AstrBot plugin/MCP tools (openbot_* filtered out).
  - astrbot_describe_tool: Get full JSON parameter schema for a plugin/MCP tool.
  - astrbot_call_tool: Directly invoke an AstrBot plugin or mcp__* tool.
  - astrbot_list_mcp_servers: List AstrBot MCP servers, status & exposed tools (secrets redacted).
  - astrbot_call_mcp_tool: Invoke an AstrBot MCP tool directly by (server_name, tool_name).
  - astrbot_manage_mcp_server: test / enable / disable / reload / save / delete an AstrBot MCP server.
  - astrbot_list_skills: List AstrBot skills (local / builtin / plugin) and their bundled files.
  - astrbot_read_skill: Read a skill's SKILL.md or bundled reference/script file to follow/invoke it.
  - astrbot_run_skill_script: Execute a Python script inside a skill's scripts/ using AstrBot's runtime.
  - astrbot_create_skill: Create/update a local AstrBot skill (SKILL.md + optional files) & activate it.
  - astrbot_manage_skill: enable / disable / write_file / delete an AstrBot skill.

Scheme 2 (OpenAPI Slash Command Runner):
  - astrbot_run_command: Run an explicit `/` AstrBot plugin command via POST /api/v1/chat
    (strictly requires leading `/` and blocks `/ask` aliases to prevent loops).
  - astrbot_send_im: Proactively send a message to an IM UMO.
    v1.5.0+: supports images/files via local callback, automatic 1800-char code-block-aware splitting,
    and -ApiKeyFile fallback. Prefers local callback POST /v1/im/send (no OpenAPI Key needed!).
    v1.6.0+: adds delivery_mode ("direct" | "relay" | "silent"), sender_name, relay_hint.
      - "direct" (default): send directly to user QQ (original behavior), with OpenAPI fallback.
      - "relay": private relay to 宿主主代理 for her to decide how to tell the user (no OpenAPI fallback).
      - "silent": silently write to 宿主主代理's conversation context without notifying user (no OpenAPI fallback).
  - astrbot_whisper: Dedicated tool for private messages to 宿主主代理 (relay/silent only, never direct).
  - astrbot_host_chat: Synchronous direct chat with the host main agent (returns reply text to OpenBot without sending to IM).
  - astrbot_reload_plugin: Whitelist-only single-plugin hot reload via POST /api/v1/plugins/reload
    (requires ASTRBOT_API_KEY with plugin scope; never exposes disable/uninstall/restart).
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp
from mcp.server.fastmcp import FastMCP

mcp = FastMCP("astrbot_tools")

ASTRBOT_BASE_URL = os.environ.get("ASTRBOT_BASE_URL", "http://127.0.0.1:6185").rstrip("/")
BLOCKED_COMMANDS = {"/ask", "/问openbot", "/问助手"}
# 允许额外补充阻断指令（逗号分隔），避免桥接插件新增别名后这里漏网
for _extra in os.environ.get("ASTRBOT_BLOCKED_COMMANDS", "").split(","):
    _extra = _extra.strip().lower()
    if _extra:
        BLOCKED_COMMANDS.add(_extra if _extra.startswith("/") else f"/{_extra}")
# 指令白名单（逗号分隔，如 "/sts2c,/weather"）；设置后 astrbot_run_command 只能跑这些指令
ALLOWED_COMMANDS = {
    item.strip().lower() if item.strip().startswith("/") else f"/{item.strip().lower()}"
    for item in os.environ.get("ASTRBOT_ALLOWED_COMMANDS", "").split(",")
    if item.strip()
}
# 允许 api_key_file 落在的根目录（除 OpenBot 自己的数据目录外，可用环境变量追加）
_DENIED_KEY_DIR_NAMES = {"automation", "astrbot_callback"}
_MAX_KEY_FILE_BYTES = 4096


def _callback_dir() -> Path:
    override = os.environ.get("OPENBOT_ASTRBOT_CALLBACK_DIR")
    if override:
        return Path(override)
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "OpenBot" / "astrbot_callback"
    return Path.home() / ".config" / "OpenBot" / "astrbot_callback"


def _read_callback_conn() -> tuple[str, str]:
    cb_dir = _callback_dir()
    url_file = cb_dir / "url"
    token_file = cb_dir / "token"
    if not url_file.exists() or not token_file.exists():
        raise FileNotFoundError(
            f"找不到 AstrBot 反向回调连接文件（{cb_dir}）。"
            "请先在 AstrBot 重载 OpenBot Bridge（v1.6.0+）并确认已开启「启用反向工具回调」。"
        )
    return (
        url_file.read_text(encoding="utf-8").strip().rstrip("/"),
        token_file.read_text(encoding="utf-8").strip(),
    )


def _allowed_key_roots() -> list[Path]:
    roots: list[Path] = []
    try:
        roots.append(_callback_dir().parent)
    except Exception:  # noqa: BLE001
        pass
    for item in os.environ.get("ASTRBOT_KEY_FILE_ROOTS", "").split(os.pathsep):
        item = item.strip()
        if item:
            roots.append(Path(item))
    return roots


def _key_path_allowed(path: Path) -> bool:
    """api_key_file 只能指向 OpenBot 自己的目录（且不在 token 目录下），否则拒绝。"""
    try:
        resolved = path.resolve()
    except OSError:
        return False
    if not resolved.is_file():
        return False
    try:
        if resolved.stat().st_size > _MAX_KEY_FILE_BYTES:
            return False
    except OSError:
        return False
    if any(part.lower() in _DENIED_KEY_DIR_NAMES for part in resolved.parts):
        return False
    for root in _allowed_key_roots():
        try:
            resolved.relative_to(root.resolve())
        except (OSError, ValueError):
            continue
        return True
    return False


def _read_openapi_key(api_key_file: str = "") -> str:
    """读取 OpenAPI Key：优先受控的 api_key_file，其次环境变量。

    任意本地路径不再可读：只能读 OpenBot 数据目录下的密钥文件
    （且不允许 automation / astrbot_callback 这两个放 token 的子目录）。
    """
    if api_key_file:
        try:
            candidate = Path(api_key_file).expanduser()
        except (OSError, ValueError, RuntimeError):
            candidate = None
        if candidate is not None and _key_path_allowed(candidate):
            try:
                val = candidate.read_text(encoding="utf-8").strip()
            except OSError:
                val = ""
            if val:
                return val
    env_val = os.environ.get("ASTRBOT_API_KEY", "").strip()
    if env_val:
        return env_val
    return ""


async def _callback_request(
    method: str,
    path: str,
    *,
    json_body: dict[str, Any] | None = None,
    params: dict[str, str] | None = None,
    timeout_s: float = 120.0,
) -> tuple[int, Any]:
    """统一的本地回调请求：自动重读 url/token、401 再试一次、连接错误重试一次。"""
    timeout = aiohttp.ClientTimeout(total=timeout_s)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for attempt in (1, 2):
            base, token = _read_callback_conn()
            headers = {"Authorization": f"Bearer {token}"}
            try:
                async with session.request(
                    method,
                    f"{base}{path}",
                    headers=headers,
                    json=json_body,
                    params=params,
                ) as resp:
                    text = await resp.text()
                    status = resp.status
            except (aiohttp.ClientError, OSError) as exc:
                if attempt == 1:
                    continue
                raise RuntimeError(
                    f"连不上 AstrBot 反向回调服务（{base}）：{exc}。"
                    "请确认 AstrBot 正在运行且 OpenBot Bridge 已重载到 v1.6.0+。"
                ) from exc

            if status == 401 and attempt == 1:
                continue
            try:
                data = json.loads(text) if text else None
            except json.JSONDecodeError:
                data = text
            return status, data
    raise RuntimeError("请求 AstrBot 反向回调服务失败。")


def _split_text_smart(text: str, limit: int = 1800) -> list[str]:
    """代码块围栏感知的智能分段：每段都保持 ``` 围栏闭合。

    与旧版的区别：旧版只数窗口里的围栏个数，前段不补闭合、后段不重开，
    代码块会被拦腰截断；这里逐行跟踪“当前是否在代码块里”，切分时前段补 ```，
    后段用 ```+语言标签重开；超长单行先硬切。
    """
    text = (text or "").strip()
    if not text:
        return []
    if len(text) <= limit:
        return [text]

    chunks: list[str] = []
    lines: list[str] = []
    size = 0
    in_fence = False
    lang = ""
    close_cost = 5  # "\n```" 加换行余量

    def flush() -> None:
        nonlocal lines, size
        if not lines:
            return
        body = "\n".join(lines).rstrip()
        if in_fence:
            body = f"{body}\n```"
        if body.strip():
            chunks.append(body)
        lines = []
        size = 0
        if in_fence:
            reopen = f"```{lang}"
            lines = [reopen]
            size = len(reopen) + 1

    def push(piece: str) -> None:
        nonlocal lines, size
        reserve = close_cost if in_fence else 0
        if lines and size + len(piece) + 1 + reserve > limit:
            flush()
        lines.append(piece)
        size += len(piece) + 1

    for raw_line in text.split("\n"):
        pieces = [raw_line]
        if len(raw_line) > limit:
            step = max(1, limit - 16)
            pieces = [raw_line[i : i + step] for i in range(0, len(raw_line), step)]
        for piece in pieces:
            push(piece)
            stripped = piece.strip()
            if stripped.startswith("```"):
                if not in_fence:
                    in_fence = True
                    lang = stripped[3:].strip()
                else:
                    in_fence = False
                    lang = ""
    flush()
    return [chunk for chunk in chunks if chunk.strip()]


def _parse_sse_text(raw_body: str) -> str:
    """从 AstrBot /api/v1/chat 的 SSE 流中提取可读文本。"""
    chunks: list[str] = []
    errors: list[str] = []
    for line in raw_body.splitlines():
        line = line.strip()
        if not line.startswith("data:"):
            continue
        payload_str = line[5:].strip()
        if not payload_str or payload_str == "[DONE]":
            continue
        try:
            evt = json.loads(payload_str)
        except json.JSONDecodeError:
            continue
        if not isinstance(evt, dict):
            continue
        etype = str(evt.get("type") or "").lower()
        chain_type = str(evt.get("chain_type") or "").lower()
        data = evt.get("data")
        if chain_type in ("reasoning", "tool_call", "tool_call_result"):
            continue
        if etype in ("plain", "text", "message", "delta"):
            if isinstance(data, str) and data:
                chunks.append(data)
            elif isinstance(data, dict):
                t = data.get("text") or data.get("content") or ""
                if t:
                    chunks.append(str(t))
        elif etype == "error":
            errors.append(str(data or evt.get("message") or "未知错误"))
        elif etype in ("image", "file", "record"):
            if data:
                chunks.append(f"[{etype}: {data}]")
    if errors and not chunks:
        return "AstrBot 返回错误：" + "；".join(errors)
    text = "".join(chunks).strip()
    if text:
        return text
    try:
        obj = json.loads(raw_body)
        if isinstance(obj, dict):
            msg = obj.get("message") or obj.get("detail") or obj.get("error")
            if msg:
                return f"AstrBot 返回：{msg}"
    except json.JSONDecodeError:
        pass
    return "（指令已执行，但未返回纯文本内容）"


# ----------------------------------------------------------------------
# 1. 插件与 MCP 统一工具接口
# ----------------------------------------------------------------------


@mcp.tool()
async def astrbot_list_tools(keyword: str = "", kind: str = "all") -> str:
    """列出 AstrBot（宿主主代理）当前已激活、可供 OpenBot 子代理直接调用的插件工具与 MCP 工具。

    自动过滤掉 openbot_* 工具以防止死循环。调用 astrbot_call_tool 前先用此工具查看名称与参数。

    Args:
        keyword: 可选关键词，按工具名、MCP 服务名或描述筛选（留空返回全部）
        kind: 筛选类型：'all'（默认，全部）、'plugin'（仅插件工具）或 'mcp'（仅 AstrBot 接入的 MCP 工具）
    """
    kind_norm = (kind or "all").strip().lower()
    if kind_norm not in ("all", "plugin", "mcp"):
        kind_norm = "all"
    try:
        status, data = await _callback_request(
            "GET", "/v1/tools", params={"kind": kind_norm}, timeout_s=15.0
        )
    except Exception as exc:  # noqa: BLE001
        return f"获取 AstrBot 工具列表失败：{exc}"
    if status != 200 or not isinstance(data, dict):
        return f"获取 AstrBot 工具列表失败（HTTP {status}）：{data}"

    tools = data.get("tools") or []
    kw = (keyword or "").strip().lower()
    if kw:
        tools = [
            t
            for t in tools
            if kw in str(t.get("name", "")).lower()
            or kw in str(t.get("description", "")).lower()
            or kw in str(t.get("mcp_server", "")).lower()
            or kw in str(t.get("mcp_tool_name", "")).lower()
        ]
    if not tools:
        return "未找到匹配的 AstrBot 工具。" if kw else "AstrBot 当前没有符合条件的激活工具。"

    lines = [f"AstrBot 可直接调用的工具（筛选={kind_norm}，共 {len(tools)} 个）："]
    for t in tools:
        name = str(t.get("name") or "")
        desc = " ".join(str(t.get("description") or "").split())[:140]
        tag = ""
        if t.get("kind") == "mcp":
            srv = str(t.get("mcp_server") or "")
            tag = f"[MCP:{srv}] " if srv else "[MCP] "
        params = t.get("parameters") or {}
        props = params.get("properties") if isinstance(params, dict) else {}
        req = set(params.get("required") or []) if isinstance(params, dict) else set()
        if isinstance(props, dict) and props:
            p_desc = ", ".join(
                f"{k}{'*' if k in req else ''}" for k in list(props.keys())[:8]
            )
            lines.append(f"- {tag}{name}({p_desc}): {desc}")
        else:
            lines.append(f"- {tag}{name}(): {desc}")
    return "\n".join(lines)


@mcp.tool()
async def astrbot_describe_tool(tool_name: str) -> str:
    """查看 AstrBot 某个插件工具或 MCP 工具的完整描述与 JSON 参数 Schema。

    Args:
        tool_name: 工具全名（例如 'sts2c_action' 或 'mcp__memos__search_memory'）
    """
    target = (tool_name or "").strip()
    if not target:
        return "tool_name 不能为空。"
    try:
        status, data = await _callback_request("GET", "/v1/tools", timeout_s=15.0)
    except Exception as exc:  # noqa: BLE001
        return f"查询工具 Schema 失败：{exc}"
    if status != 200 or not isinstance(data, dict):
        return f"查询工具 Schema 失败（HTTP {status}）：{data}"
    for t in data.get("tools") or []:
        if str(t.get("name") or "") == target or str(t.get("mcp_tool_name") or "") == target:
            return json.dumps(t, ensure_ascii=False, indent=2)
    return f"未找到已激活的 AstrBot 工具：{target}"


@mcp.tool()
async def astrbot_call_tool(tool_name: str, arguments_json: str = "{}", umo: str = "") -> str:
    """直接调用 AstrBot（宿主主代理）的某个插件工具或 mcp__* 工具（不经过宿主主代理主模型，零套娃循环）。

    v1.5.0 新增：可选参数 umo，非空时在请求 JSON 中附带 "umo" 字段，配合插件端消除跨会话串号。

    Args:
        tool_name: 工具名（通过 astrbot_list_tools 查看，不能以 openbot_ 开头）
        arguments_json: JSON 对象格式的参数，例如 '{"query": "重击"}'；无参数传 '{}'
        umo: 可选，目标会话 UMO（如 'aiocqhttp:FriendMessage:123456'），用于工具内需会话上下文的场景
    """
    name = (tool_name or "").strip()
    if not name:
        return "tool_name 不能为空。"
    if name.lower().startswith("openbot_"):
        return "禁止反调 openbot_* 工具，以防止子代理死循环。"

    try:
        args = json.loads(arguments_json or "{}")
    except json.JSONDecodeError as exc:
        return f"arguments_json 不是合法 JSON：{exc}"
    if not isinstance(args, dict):
        return "arguments_json 必须是 JSON 对象（例如 {}）。"

    # 透传 umo 到回调请求顶层，用于消除跨会话串号（绝不塞进工具的 arguments）
    body: dict[str, Any] = {"arguments": args}
    umo_val = (umo or "").strip()
    if umo_val:
        body["umo"] = umo_val

    try:
        status, data = await _callback_request(
            "POST",
            f"/v1/tools/{quote(name, safe='')}/call",
            json_body=body,
            timeout_s=180.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"调用 AstrBot 工具 {name} 失败：{exc}"

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        return str(data.get("result") or "（执行完成，无文字输出）")
    err = data.get("error") if isinstance(data, dict) else data
    return f"调用 AstrBot 工具 {name} 失败（HTTP {status}）：{err}"


# ----------------------------------------------------------------------
# 2. AstrBot MCP 服务专属接口（列举 / 按服务名直调 / 管理）
# ----------------------------------------------------------------------


@mcp.tool()
async def astrbot_list_mcp_servers() -> str:
    """列出 AstrBot（宿主主代理）配置与运行中的所有 MCP 服务、连接状态及其暴露的 MCP 工具。

    所有敏感环境变量和请求头均已脱敏，不会暴露密钥。
    """
    try:
        status, data = await _callback_request("GET", "/v1/mcp/servers", timeout_s=15.0)
    except Exception as exc:  # noqa: BLE001
        return f"获取 AstrBot MCP 服务列表失败：{exc}"
    if status != 200 or not isinstance(data, dict):
        return f"获取 AstrBot MCP 服务列表失败（HTTP {status}）：{data}"

    servers = data.get("servers") or []
    if not servers:
        return "AstrBot 当前没有配置任何 MCP 服务。"

    lines = [f"AstrBot MCP 服务列表（共 {len(servers)} 个）："]
    for srv in servers:
        name = str(srv.get("name") or "")
        active = "已启用" if srv.get("active") else "已停用"
        conn = "已连接" if srv.get("connected") else "未连接"
        transport = str(srv.get("transport") or "unknown")
        tools = srv.get("tools") or []
        lines.append(f"\n### {name}（{active} / {conn} / {transport}，工具 {len(tools)} 个）")
        for t in tools:
            orig = str(t.get("mcp_tool_name") or t.get("full_name") or "")
            full = str(t.get("full_name") or "")
            desc = " ".join(str(t.get("description") or "").split())[:120]
            params = t.get("parameters") or {}
            props = params.get("properties") if isinstance(params, dict) else {}
            req = set(params.get("required") or []) if isinstance(params, dict) else set()
            p_desc = (
                ", ".join(f"{k}{'*' if k in req else ''}" for k in list(props.keys())[:8])
                if isinstance(props, dict)
                else ""
            )
            lines.append(f"- {orig}({p_desc}) [全名: {full}]: {desc}")
    return "\n".join(lines)


@mcp.tool()
async def astrbot_call_mcp_tool(
    server_name: str, tool_name: str, arguments_json: str = "{}", umo: str = ""
) -> str:
    """按 AstrBot MCP 服务名和原始工具名直接调用该 MCP 工具（无需记 mcp__ 哈希前缀）。

    v1.5.0 新增：可选参数 umo，透传给回调端消除跨会话串号。

    Args:
        server_name: AstrBot 中的 MCP 服务名（例如 'memos'），可通过 astrbot_list_mcp_servers 查看
        tool_name: 该 MCP 服务下的工具名（支持原始名如 'search_memory' 或全名）
        arguments_json: JSON 对象格式的参数，例如 '{"query": "喜好"}'；无参数传 '{}'
        umo: 可选，目标会话 UMO，透传给回调端
    """
    sname = (server_name or "").strip()
    tname = (tool_name or "").strip()
    if not sname or not tname:
        return "server_name 和 tool_name 均不能为空。"
    try:
        args = json.loads(arguments_json or "{}")
    except json.JSONDecodeError as exc:
        return f"arguments_json 不是合法 JSON：{exc}"
    if not isinstance(args, dict):
        return "arguments_json 必须是 JSON 对象。"

    body: dict[str, Any] = {"arguments": args}
    umo_val = (umo or "").strip()
    if umo_val:
        body["umo"] = umo_val

    try:
        status, data = await _callback_request(
            "POST",
            f"/v1/mcp/servers/{quote(sname, safe='')}/tools/{quote(tname, safe='')}/call",
            json_body=body,
            timeout_s=180.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"调用 AstrBot MCP 工具 {sname}/{tname} 失败：{exc}"

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        return str(data.get("result") or "（执行完成，无文字输出）")
    err = data.get("error") if isinstance(data, dict) else data
    return f"调用 AstrBot MCP 工具 {sname}/{tname} 失败（HTTP {status}）：{err}"


@mcp.tool()
async def astrbot_manage_mcp_server(
    server_name: str, action: str, config_json: str = ""
) -> str:
    """管理 AstrBot（宿主主代理）里的 MCP 服务：测试连通、启用、停用、重载、保存新配置或删除。

    安全限制：禁止把 astrbot_mcp_server 自身注册回 AstrBot，且绝不回显密钥或环境变量。

    Args:
        server_name: MCP 服务名称
        action: 操作类型：'test' | 'enable' | 'disable' | 'reload' | 'save' | 'delete'
        config_json: 仅在 action='save'（必填）或 action='test'（可选）时提供的 MCP 服务配置 JSON 对象
    """
    sname = (server_name or "").strip()
    act = (action or "").strip().lower()
    if not sname:
        return "server_name 不能为空。"
    if act not in ("test", "enable", "disable", "reload", "save", "delete"):
        return "不支持的 action，可选：test / enable / disable / reload / save / delete。"

    payload: dict[str, Any] = {"action": act}
    if (config_json or "").strip():
        try:
            cfg = json.loads(config_json)
        except json.JSONDecodeError as exc:
            return f"config_json 不是合法 JSON：{exc}"
        if not isinstance(cfg, dict):
            return "config_json 必须是 JSON 对象。"
        payload["config"] = cfg
    elif act == "save":
        return "action='save' 时必须提供 config_json。"

    try:
        status, data = await _callback_request(
            "POST",
            f"/v1/mcp/servers/{quote(sname, safe='')}/action",
            json_body=payload,
            timeout_s=90.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"管理 AstrBot MCP 服务 {sname} ({act}) 失败：{exc}"

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        if act == "test":
            tools = data.get("tools") or []
            return f"MCP 服务 {sname} 测试连通成功，发现 {len(tools)} 个工具：{', '.join(tools)}"
        return f"MCP 服务 {sname} 执行 {act} 成功：{json.dumps(data, ensure_ascii=False)}"
    err = data.get("error") if isinstance(data, dict) else data
    return f"管理 AstrBot MCP 服务 {sname} ({act}) 失败（HTTP {status}）：{err}"


# ----------------------------------------------------------------------
# 3. AstrBot 技能（Skills）列举 / 读取 / 脚本执行 / 创建 / 管理
# ----------------------------------------------------------------------


@mcp.tool()
async def astrbot_list_skills(active_only: bool = False, keyword: str = "") -> str:
    """列出 AstrBot（宿主主代理）当前所有技能（含本地自建技能、内置技能和插件技能）及其启用状态与附属文件。

    调用或修改宿主主代理的技能前，先用本工具查看技能名与路径。

    Args:
        active_only: 为 True 时只返回已启用的技能；默认 False 返回全部
        keyword: 可选关键词，按技能名或描述筛选
    """
    try:
        status, data = await _callback_request(
            "GET",
            "/v1/skills",
            params={"active_only": "1" if active_only else "0"},
            timeout_s=15.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"获取 AstrBot 技能列表失败：{exc}"
    if status != 200 or not isinstance(data, dict):
        return f"获取 AstrBot 技能列表失败（HTTP {status}）：{data}"

    skills = data.get("skills") or []
    kw = (keyword or "").strip().lower()
    if kw:
        skills = [
            s
            for s in skills
            if kw in str(s.get("name", "")).lower()
            or kw in str(s.get("description", "")).lower()
        ]
    if not skills:
        return "未找到匹配的 AstrBot 技能。" if kw else "AstrBot 当前没有技能。"

    lines = [
        f"AstrBot 技能列表（共 {len(skills)} 个，本地技能目录：{data.get('skills_root', '')}）："
    ]
    for s in skills:
        name = str(s.get("name") or "")
        state = "已启用" if s.get("active") else "已停用"
        src = str(s.get("source_type") or "local_only")
        ro = "只读" if s.get("readonly") else "可编辑"
        desc = " ".join(str(s.get("description") or "").split())[:160]
        files = s.get("files") or []
        f_hint = f" | 文件: {', '.join(files[:8])}" if files else ""
        lines.append(f"- **{name}** [{state} / {src} / {ro}]: {desc}{f_hint}")
    return "\n".join(lines)


@mcp.tool()
async def astrbot_read_skill(name: str, relative_path: str = "SKILL.md") -> str:
    """读取 AstrBot（宿主主代理）某个技能的 SKILL.md 正文或附属脚本/参考文件，供 OpenBot 直接按技能执行（技能调用）。

    读完 SKILL.md 后，你可以按其中的步骤配合 astrbot_call_tool / astrbot_call_mcp_tool / astrbot_run_skill_script 完成技能执行。

    Args:
        name: 技能名称（通过 astrbot_list_skills 查看，例如 'song-voice-bubble'）
        relative_path: 技能目录内的相对路径，默认 'SKILL.md'，也可读取 'scripts/xxx.py' 或 'references/xxx.md'
    """
    sname = (name or "").strip()
    rel = (relative_path or "SKILL.md").strip() or "SKILL.md"
    if not sname:
        return "name 不能为空。"
    try:
        status, data = await _callback_request(
            "GET",
            f"/v1/skills/{quote(sname, safe='')}/file",
            params={"path": rel},
            timeout_s=15.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"读取 AstrBot 技能 {sname} 失败：{exc}"
    if status != 200 or not isinstance(data, dict):
        err = data.get("error") if isinstance(data, dict) else data
        return f"读取 AstrBot 技能 {sname}/{rel} 失败（HTTP {status}）：{err}"

    skill = data.get("skill") or {}
    files = skill.get("files") or []
    header = (
        f"# AstrBot Skill: {sname}\n"
        f"- 当前文件: {data.get('relative_path')} ({data.get('path')})\n"
        f"- 技能目录: {skill.get('dir')}\n"
        f"- 状态: {'已启用' if skill.get('active') else '已停用'} / {'只读' if skill.get('readonly') else '可编辑'}\n"
        f"- AstrBot Python: {data.get('python_executable')}\n"
        f"- 目录内文件: {', '.join(files) if files else '仅 SKILL.md'}\n"
        f"---\n"
    )
    return header + str(data.get("content") or "")


@mcp.tool()
async def astrbot_run_skill_script(
    name: str,
    script_path: str,
    args_json: str = "[]",
    timeout_seconds: int = 60,
) -> str:
    """在 AstrBot 同款 Python 运行时中执行某个技能 scripts/ 目录内的 Python 脚本（用于执行技能里的确定性脚本）。

    Args:
        name: 技能名称（例如 'song-voice-bubble'）
        script_path: scripts/ 下的 .py 脚本路径（例如 'scripts/audio_duration.py' 或 'audio_duration.py'）
        args_json: JSON 字符串数组格式的命令行参数，例如 '["C:/path/to/song.mp3"]'
        timeout_seconds: 执行超时秒数（5-180，默认 60）
    """
    sname = (name or "").strip()
    spath = (script_path or "").strip()
    if not sname or not spath:
        return "name 和 script_path 均不能为空。"
    try:
        args = json.loads(args_json or "[]")
    except json.JSONDecodeError as exc:
        return f"args_json 不是合法 JSON：{exc}"
    if not isinstance(args, list) or not all(isinstance(x, str) for x in args):
        return "args_json 必须是字符串数组（例如 '[\"--help\"]'）。"

    try:
        status, data = await _callback_request(
            "POST",
            f"/v1/skills/{quote(sname, safe='')}/run_script",
            json_body={
                "script_path": spath,
                "args": args,
                "timeout_seconds": int(timeout_seconds),
            },
            timeout_s=float(max(15, min(200, int(timeout_seconds) + 15))),
        )
    except Exception as exc:  # noqa: BLE001
        return f"执行技能脚本 {sname}/{spath} 失败：{exc}"

    if isinstance(data, dict) and "returncode" in data:
        parts = [f"脚本 {data.get('script')} 退出码：{data.get('returncode')}"]
        if data.get("stdout"):
            parts.append(f"[stdout]\n{data['stdout']}")
        if data.get("stderr"):
            parts.append(f"[stderr]\n{data['stderr']}")
        return "\n".join(parts)
    err = data.get("error") if isinstance(data, dict) else data
    return f"执行技能脚本 {sname}/{spath} 失败（HTTP {status}）：{err}"


@mcp.tool()
async def astrbot_create_skill(
    name: str,
    description: str,
    instructions: str,
    files_json: str = "{}",
    overwrite: bool = False,
    activate: bool = True,
) -> str:
    """在 AstrBot（宿主主代理）的本地技能目录创建或更新一个标准技能（SKILL.md + 可选附属文件）并自动启用。

    创建后宿主主代理下一轮对话就能直接发现并按 SKILL.md 使用该技能。

    Args:
        name: 技能名（仅允许小写字母、数字、点、下划线、连字符，1-64 字符，例如 'daily-brief'）
        description: 触发条件与功能简述（会写入 YAML frontmatter 的 description）
        instructions: SKILL.md 正文步骤（若已含 --- frontmatter 会原样保留；否则自动补齐标准 frontmatter）
        files_json: 可选 JSON 对象，附加写入的脚本/参考/模板文件，例如 '{"scripts/run.py": "print(1)"}'
        overwrite: 目标本地技能已存在时是否允许覆盖（默认 False）
        activate: 创建后是否立即启用（默认 True）
    """
    sname = (name or "").strip()
    if not sname:
        return "name 不能为空。"
    try:
        extra_files = json.loads(files_json or "{}")
    except json.JSONDecodeError as exc:
        return f"files_json 不是合法 JSON：{exc}"
    if not isinstance(extra_files, dict):
        return "files_json 必须是 {相对路径: 文本内容} 的 JSON 对象。"

    try:
        status, data = await _callback_request(
            "POST",
            "/v1/skills",
            json_body={
                "name": sname,
                "description": description,
                "instructions": instructions,
                "files": extra_files,
                "overwrite": bool(overwrite),
                "activate": bool(activate),
            },
            timeout_s=30.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"创建 AstrBot 技能 {sname} 失败：{exc}"

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        sk = data.get("skill") or {}
        files = sk.get("files") or []
        return (
            f"已创建 AstrBot 技能 **{sk.get('name', sname)}**（状态：{'已启用' if sk.get('active') else '已停用'}）。\n"
            f"- 路径：{sk.get('path')}\n"
            f"- 包含文件：{', '.join(files) if files else 'SKILL.md'}"
        )
    err = data.get("error") if isinstance(data, dict) else data
    return f"创建 AstrBot 技能 {sname} 失败（HTTP {status}）：{err}"


@mcp.tool()
async def astrbot_manage_skill(
    action: str,
    name: str,
    relative_path: str = "",
    content: str = "",
    confirm: bool = False,
) -> str:
    """管理 AstrBot（宿主主代理）的已有技能：启用、停用、修改本地技能内文件或删除本地技能。

    v1.5.0 新增：action='delete' 时可传 confirm=true 以通过配置 require_delete_confirm 的二次确认。

    Args:
        action: 操作类型：'enable' | 'disable' | 'write_file' | 'delete'
        name: 技能名称
        relative_path: 仅 action='write_file' 时必填（如 'SKILL.md' 或 'scripts/helper.py'）
        content: 仅 action='write_file' 时必填，完整 UTF-8 文本内容
        confirm: 仅 action='delete' 时生效，配合服务端 require_delete_confirm 开关
    """
    act = (action or "").strip().lower()
    sname = (name or "").strip()
    if act not in ("enable", "disable", "write_file", "delete"):
        return "不支持的 action，可选：enable / disable / write_file / delete。"
    if not sname:
        return "name 不能为空。"

    payload: dict[str, Any] = {"action": act}
    if act == "write_file":
        if not (relative_path or "").strip():
            return "action='write_file' 时必须提供 relative_path。"
        payload["relative_path"] = relative_path.strip()
        payload["content"] = content
    elif act == "delete" and confirm:
        payload["confirm"] = True

    try:
        status, data = await _callback_request(
            "POST",
            f"/v1/skills/{quote(sname, safe='')}/action",
            json_body=payload,
            timeout_s=30.0,
        )
    except Exception as exc:  # noqa: BLE001
        return f"管理 AstrBot 技能 {sname} ({act}) 失败：{exc}"

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        return f"AstrBot 技能 {sname} 执行 {act} 成功：{json.dumps(data, ensure_ascii=False)}"
    err = data.get("error") if isinstance(data, dict) else data
    return f"管理 AstrBot 技能 {sname} ({act}) 失败（HTTP {status}）：{err}"


# ----------------------------------------------------------------------
# 4. 方案 2：OpenAPI `/` 指令执行与主动推送
# ----------------------------------------------------------------------


@mcp.tool()
async def astrbot_run_command(
    command: str,
    session_id: str = "openbot_cmd",
    username: str = "openbot",
    api_key_file: str = "",
) -> str:
    """通过 AstrBot OpenAPI（POST /api/v1/chat）执行一条明确的 `/` 插件指令（方案 2）。

    安全限制：command 必须以 `/` 开头，且禁止 `/ask` 等桥接指令，防止触发宿主主代理主模型套娃循环。
    需要配置带 chat 权限的 ASTRBOT_API_KEY（环境变量或 api_key_file）。

    Args:
        command: 要执行的 AstrBot 插件指令，必须以 `/` 开头，例如 '/sts2c 状态'
        session_id: 可选 WebChat 会话 ID，默认 'openbot_cmd'
        username: 调用用户名（AstrBot OpenAPI 必填，默认 'openbot'；若 API Key 勾选 chat:admin 可传管理员用户名）
        api_key_file: 可选密钥文件路径（如 OpenBot Vault 提供的 ASTRBOT_API_KEY 路径）
    """
    cmd = (command or "").strip()
    # 归一化：全角斜杠、首尾引号都当普通 `/` 指令处理，避免用变体绕过阻断名单
    cmd = cmd.strip("\"'“”‘’")
    cmd = cmd.replace("／", "/")
    if not cmd.startswith("/"):
        return "安全限制：astrbot_run_command 只允许执行以 `/` 开头的明确插件指令，不能发送普通聊天文本（防止触发主模型套娃循环）。"
    head = cmd.split(None, 1)[0].lower()
    head_base = head.split("@", 1)[0]
    if head in BLOCKED_COMMANDS or head_base in BLOCKED_COMMANDS:
        return f"安全限制：禁止通过 astrbot_run_command 反调 {head}。"
    if ALLOWED_COMMANDS and head not in ALLOWED_COMMANDS and head_base not in ALLOWED_COMMANDS:
        return (
            f"安全限制：{head} 不在指令白名单内。"
            f"当前只允许：{', '.join(sorted(ALLOWED_COMMANDS))}（用 ASTRBOT_ALLOWED_COMMANDS 配置）。"
        )

    api_key = _read_openapi_key(api_key_file)
    if not api_key:
        return (
            "缺少 ASTRBOT_API_KEY。请在 AstrBot「设置 > OpenAPI」创建勾选 chat（管理员指令另勾 chat:admin）权限的 API Key，"
            "并保存到 OpenBot Vault（名称 ASTRBOT_API_KEY），或通过 api_key_file 传入密钥文件路径。"
        )

    payload: dict[str, Any] = {
        "message": cmd,
        "session_id": (session_id or "openbot_cmd").strip(),
        "username": (username or "openbot").strip(),
        "enable_streaming": False,
    }

    timeout = aiohttp.ClientTimeout(total=120.0)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(
                f"{ASTRBOT_BASE_URL}/api/v1/chat",
                headers={"Authorization": f"Bearer {api_key}"},
                json=payload,
            ) as resp:
                raw = await resp.text()
                if resp.status >= 400:
                    return f"AstrBot OpenAPI 执行失败（HTTP {resp.status}）：{raw[:400]}"
                return _parse_sse_text(raw)
    except Exception as exc:  # noqa: BLE001
        return f"调用 AstrBot OpenAPI 失败：{exc}"


@mcp.tool()
async def astrbot_send_im(
    umo: str,
    text: str = "",
    image_path: str = "",
    file_path: str = "",
    api_key_file: str = "",
    delivery_mode: str = "direct",
    sender_name: str = "",
    relay_hint: str = "",
    urgent: bool = False,
) -> str:
    r"""通过 AstrBot 主动推送消息到指定 IM 会话（v1.6.0 升级，v1.7.0 增加 urgent）。

    三种投递模式（delivery_mode）：
      - "direct"（默认）：直接发给用户 QQ（原有行为），本地回调优先，回调挂了可降级 OpenAPI。
      - "relay"：私下转述给宿主主代理，由宿主主代理用自己口吻决定怎么告诉用户，**绝不降级 OpenAPI 直发**。
      - "silent"：静默写入宿主主代理对话上下文，不发 QQ、不唤醒宿主主代理，**绝不降级 OpenAPI 直发**。

    优先通道（无需 OpenAPI Key）：
      - 本地回调 POST /v1/im/send（自动读取 %APPDATA%\OpenBot\astrbot_callback\url 与 token）
      - 支持 text、images（本地图片路径，分号分隔）、files（本地文件附件路径，分号分隔）
      - 自动 1800 字代码块围栏感知分段、会话锁、0.5s 间隔、失败重试
    降级通道（仅 delivery_mode="direct" 时可用，纯文本）：
      - OpenAPI POST /api/v1/im/messages（需 ASTRBOT_API_KEY，im 权限）
      - 同等分段、重试、间隔策略

    【红线安全规则】：
    当 delivery_mode 为 "relay" 或 "silent" 时，若本地回调不可用或请求抛异常，
    **绝对禁止降级走 OpenAPI /api/v1/im/messages**！必须直接返回明确错误提示，
    说明私下转述/静默留档必须通过本机 AstrBot 回调通道完成，为防把私密沟通泄露到 QQ，已拒绝降级直发。

    Args:
        umo: 目标会话 UMO（例如 'aiocqhttp:FriendMessage:123456'）
        text: 要发送的文本内容（可为空，但至少 text/image_path/file_path 三者之一非空）
        image_path: 可选，本地图片文件路径，支持多个用 ; 分隔（如 "C:/a.png;C:/b.png"）
        file_path: 可选，作为 QQ 文件附件发送的本地文件路径，支持多个用 ; 分隔
        api_key_file: 可选密钥文件路径（OpenBot Vault 的 ASTRBOT_API_KEY 路径），仅 direct 模式降级时需要
        delivery_mode: 投递模式，"direct" | "relay" | "silent"（默认 "direct"）
        sender_name: 可选，标注发送方伙伴名称（如 "AgentA"），用于 relay/silent 模式标识来源
        relay_hint: 可选，给宿主主代理的转述提示（如 "轻松口吻转告用户即可"），仅 relay 模式生效
        urgent: 可选，紧急消息在夜间免打扰时段也照常转述（默认 False，会被降级为静默留档）
    """
    umo = (umo or "").strip()
    text = (text or "").strip()
    image_path = (image_path or "").strip()
    file_path = (file_path or "").strip()
    delivery_mode = (delivery_mode or "direct").strip().lower()
    sender_name = (sender_name or "").strip()
    relay_hint = (relay_hint or "").strip()

    if delivery_mode not in ("direct", "relay", "silent"):
        return f"非法 delivery_mode：{delivery_mode}，仅支持 direct / relay / silent。"

    if not umo:
        return "umo 不能为空。"
    if not text and not image_path and not file_path:
        return "text、image_path、file_path 至少要提供一个非空项。"

    # 解析图片/文件路径（分号分隔）
    images = [p.strip() for p in image_path.split(";") if p.strip()] if image_path else []
    files = [p.strip() for p in file_path.split(";") if p.strip()] if file_path else []

    # 校验媒体文件路径
    for img in images:
        if not Path(img).is_file():
            return f"图片文件不存在：{img}"
    for f in files:
        if not Path(f).is_file():
            return f"附件文件不存在：{f}"

    # 构造回调请求体
    payload = {
        "umo": umo,
        "text": text,
        "images": images,
        "files": files,
        "delivery_mode": delivery_mode,
    }
    if sender_name:
        payload["sender_name"] = sender_name
    if relay_hint:
        payload["relay_hint"] = relay_hint
    if urgent:
        payload["urgent"] = True

    # 尝试走本地回调
    try:
        status, data = await _callback_request(
            "POST", "/v1/im/send", json_body=payload, timeout_s=120.0
        )
        if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
            if data.get("quiet_degraded"):
                return (
                    "当前处于夜间免打扰时段，本次转述已自动改为静默留档"
                    "（未唤醒宿主主代理、未发 QQ）。"
                )
            # 根据 delivery_mode 生成清晰的中文结果文案
            if delivery_mode == "direct":
                return f"已发送到 {umo}（本地回调直发，段数：{data.get('sent_chunks', 0)}，媒体：{data.get('sent_media', 0)}）"
            elif delivery_mode == "relay":
                deferred = bool(data.get("deferred", False))
                fallback = bool(data.get("fallback_used", False))
                silent = bool(data.get("silent", False))
                if deferred:
                    return "已提交私下转述给宿主主代理（当前会话忙碌，已转入后台排队，空闲后自动处理）。"
                elif fallback:
                    return (
                        f"私下转述已降级直发（回调配置允许降级），"
                        f"段数：{data.get('sent_chunks', 0)}，媒体：{data.get('sent_media', 0)}"
                    )
                elif silent:
                    return "私下转述已送达宿主主代理，她判断当前无需打扰用户（未发消息）。"
                else:
                    return "私下转述已完成（宿主主代理已消化并按自己的口吻回复用户，已写入对话历史）。"
            else:  # silent
                return f"已静默写入宿主主代理对话上下文（用户未看到），同步状态：{'成功' if data.get('synced') else '失败'}"
        err = data.get("error") if isinstance(data, dict) else data
        return f"本地回调发送失败（HTTP {status}）：{err}"
    except (FileNotFoundError, RuntimeError, aiohttp.ClientError, OSError) as exc:
        # 回调不可用
        if delivery_mode in ("relay", "silent"):
            # 【红线安全规则】：relay/silent 模式绝不降级 OpenAPI
            return (
                f"本地回调不可用（{type(exc).__name__}），delivery_mode={delivery_mode} 禁止降级 OpenAPI 直发。"
                "私下转述/静默留档必须通过本机 AstrBot 回调通道完成，为防把私密沟通泄露到 QQ，已拒绝降级。"
                "请确认 AstrBot 正在运行且 OpenBot Bridge 已重载到 v1.6.0+ 并开启反向工具回调。"
            )
        # direct 模式允许降级
        pass

    # 降级：OpenAPI 纯文本（仅 direct 模式）
    api_key = _read_openapi_key(api_key_file)
    if not api_key:
        return "本地回调不可用，且缺少 ASTRBOT_API_KEY（需勾选 im 权限）。请检查回调服务或提供 api_key_file。"

    # 纯文本分段发送
    chunks = _split_text_smart(text, 1800)
    if not chunks and not text:
        # 只有媒体但回调挂了，OpenAPI 不支持媒体，报错
        return "本地回调不可用，OpenAPI 降级路径不支持发送图片/文件。请确保回调服务正常运行。"

    endpoint = f"{ASTRBOT_BASE_URL}/api/v1/im/messages"
    headers = {"Authorization": f"Bearer {api_key}"}
    timeout = aiohttp.ClientTimeout(total=60.0)
    sent = 0
    failed = 0
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for idx, chunk in enumerate(chunks):
            payload = {"umo": umo, "message": [{"type": "plain", "text": chunk}]}
            for attempt in range(3):
                try:
                    async with session.post(endpoint, headers=headers, json=payload) as resp:
                        raw = await resp.text()
                        if resp.status < 400:
                            sent += 1
                            break
                        if attempt == 2:
                            failed += 1
                except Exception:
                    if attempt == 2:
                        failed += 1
            if idx < len(chunks) - 1:
                await asyncio.sleep(0.5)

    if failed > 0:
        return f"发送完成但有 {failed} 段失败（共 {len(chunks)} 段）。"
    return f"已发送到 {umo}（OpenAPI 降级直发，{sent} 段）"


@mcp.tool()
async def astrbot_whisper(
    umo: str,
    text: str,
    mode: str = "relay",
    sender_name: str = "",
    relay_hint: str = "",
    image_path: str = "",
    file_path: str = "",
    urgent: bool = False,
) -> str:
    """给 AstrBot（宿主主代理）发私下消息，不直接贴给 QQ 用户。

    专用于 OpenBot 伙伴与宿主主代理的私下协作/后台汇报，天然继承「绝不降级 OpenAPI 直发 QQ」的安全边界。

    模式（mode）：
      - "relay"（默认）：唤醒宿主主代理消化后用她自己的口吻决定怎么告诉用户。
      - "silent"：仅悄悄写入宿主主代理对话上下文，不打扰用户、不唤醒宿主主代理发言。

    严格校验：mode 必须是 "relay" 或 "silent"，拒绝 "direct" 或其他非法值。
    内部复用 astrbot_send_im(..., delivery_mode=mode, ...) 实现。

    Args:
        umo: 目标会话 UMO（如 'aiocqhttp:FriendMessage:123456'）
        text: 要发送的文本内容（必填，非空）
        mode: 投递模式，"relay" | "silent"（默认 "relay"）
        sender_name: 可选，标注发送方伙伴名称（如 "AgentA"）
        relay_hint: 可选，给宿主主代理的转述提示（如 "轻松口吻转告用户即可"），仅 relay 模式生效
        image_path: 可选，本地图片文件路径，支持多个用 ; 分隔
        file_path: 可选，作为 QQ 文件附件发送的本地文件路径，支持多个用 ; 分隔
        urgent: 可选，紧急消息在夜间免打扰时段也照常转述（默认 False）
    """
    mode = (mode or "relay").strip().lower()
    if mode not in ("relay", "silent"):
        return f"astrbot_whisper 仅支持 mode=relay 或 mode=silent，收到非法值：{mode}。"

    if not umo or not umo.strip():
        return "umo 不能为空。"
    if not text or not text.strip():
        return "text 不能为空。"

    # 直接复用 astrbot_send_im，传递 delivery_mode=mode，天然继承红线安全规则
    return await astrbot_send_im(
        umo=umo,
        text=text,
        image_path=image_path,
        file_path=file_path,
        api_key_file="",  # whisper 模式不走 OpenAPI 降级，无需传 key
        delivery_mode=mode,
        sender_name=sender_name,
        relay_hint=relay_hint,
        urgent=urgent,
    )


@mcp.tool()
async def astrbot_host_chat(
    umo: str,
    message: str,
    channel_name: str = "",
    sender_name: str = "",
    recent_context: str = "",
    allow_tools: bool = False,
    persist_history: bool = False,
) -> str:
    """同步请 AstrBot 宿主主代理以真实人格和当前会话记忆回复一条消息，直接返回正文且不发到 IM/QQ。

    专用于 OpenBot 群聊/频道中的宿主分身直连本体场景：
      - 绝不向 QQ/IM 发出任何消息；
      - 默认只读宿主当前会话历史（persist_history=False），不污染原 1对1 聊天历史与前缀缓存；
      - 默认纯人格对话模式（allow_tools=False），响应快、省额度；
      - 仅走本机回调 POST /v1/host/chat，回调不可用时直接返回错误，绝不降级 OpenAPI。

    Args:
        umo: 宿主目标会话 UMO（用于加载对应人格与对话上下文，如 'aiocqhttp:FriendMessage:123456'）
        message: 需要宿主回复的当前消息正文（必填）
        channel_name: 可选，所在 OpenBot 群聊/频道名称（如 '协作群'、'闲聊'）
        sender_name: 可选，当前发言者名称（如 '用户' 或伙伴名）
        recent_context: 可选，群聊近期几轮上下文摘要，帮助宿主衔接话题
        allow_tools: 可选，是否允许宿主调用只读记忆/知识库搜索工具（默认 False）
        persist_history: 可选，是否将本轮群聊写入宿主原 IM 对话历史（默认 False）
    """
    target_umo = (umo or os.environ.get("OPENBOT_DEFAULT_HOST_UMO", "")).strip()
    msg_text = (message or "").strip()
    if not target_umo:
        return "umo 不能为空（需指定要直连的宿主会话 UMO）。"
    if not msg_text:
        return "message 不能为空。"

    body: dict[str, Any] = {
        "umo": target_umo,
        "message": msg_text,
        "channel_name": (channel_name or "").strip(),
        "sender_name": (sender_name or "").strip(),
        "recent_context": (recent_context or "").strip(),
        "allow_tools": bool(allow_tools),
        "persist_history": bool(persist_history),
    }

    try:
        status, data = await _callback_request(
            "POST", "/v1/host/chat", json_body=body, timeout_s=130.0
        )
    except (FileNotFoundError, RuntimeError, aiohttp.ClientError, OSError) as exc:
        return (
            f"本地回调不可用（{type(exc).__name__}），无法直连宿主本体。"
            "请确认 AstrBot 正在运行且 OpenBot Bridge 已重载到最新版本并开启反向工具回调。"
        )

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        if data.get("silent"):
            return "[NO_REPLY]"
        reply = str(data.get("reply") or "").strip()
        return reply if reply else "[NO_REPLY]"

    err = data.get("error") if isinstance(data, dict) else data
    if status == 503:
        return f"宿主当前正忙（HTTP 503）：{err}"
    return f"直连宿主本体失败（HTTP {status}）：{err}"


@mcp.tool()
async def astrbot_report_progress(
    task_token: str,
    stage: str,
    detail: str = "",
    percent: int | None = None,
    notify: bool = False,
    umo: str = "",
) -> str:
    """向 AstrBot OpenBot Bridge 上报后台任务的进度心跳（v1.7.0）。

    默认只更新任务状态（用户可在 /ask tasks、/ask last 看到，或让宿主主代理用
    openbot_task_status 查询），不会往 QQ 刷屏；只有 notify=true 且插件允许时
    才会发一条精简进度提醒（受最小间隔节流与夜间免打扰控制）。

    【红线安全规则】：本工具只走本机回调 POST /v1/tasks/{task_token}/progress，
    回调不可用时直接返回明确错误，绝不降级 OpenAPI。

    Args:
        task_token: 任务短号（如 a1b2，派发时返回的 #编号）或投递号
        stage: 当前阶段简述（如 "定位根因"、"跑测试中"），必填
        detail: 可选，细节说明
        percent: 可选，进度百分比 0~100
        notify: 可选，是否请求发一条 QQ 进度提醒（默认 False）
        umo: 可选，会话 UMO（本接口按任务号查找，仅用于日志）
    """
    token = (task_token or "").strip().lstrip("#")
    stage_text = (stage or "").strip()
    if not token:
        return "task_token 不能为空（任务短号或投递号）。"
    if not stage_text:
        return "stage 不能为空。"

    body: dict[str, Any] = {"stage": stage_text}
    if detail:
        body["detail"] = detail
    if percent is not None:
        try:
            pct = int(percent)
        except (TypeError, ValueError):
            return "percent 必须是 0~100 的整数。"
        if pct < 0 or pct > 100:
            return "percent 必须是 0~100 的整数。"
        body["percent"] = pct
    if notify:
        body["notify"] = True
    if umo:
        body["umo"] = umo.strip()

    path = f"/v1/tasks/{quote(token, safe='')}/progress"
    try:
        status, data = await _callback_request(
            "POST", path, json_body=body, timeout_s=30.0
        )
    except (FileNotFoundError, RuntimeError, aiohttp.ClientError, OSError) as exc:
        return (
            f"本地回调不可用（{type(exc).__name__}），进度上报已中止。"
            "本工具只走本机 AstrBot 回调通道，绝不降级 OpenAPI。"
            "请确认 AstrBot 正在运行且 OpenBot Bridge 已重载到 v1.7.0+。"
        )

    if status == 200 and isinstance(data, dict) and data.get("status") == "ok":
        if data.get("already_finished"):
            return (
                f"任务 #{data.get('short_id')} 已结束（{data.get('task_status')}），"
                "进度未覆盖。"
            )
        tail = (
            "（已按配置发出 QQ 提醒）"
            if data.get("notified")
            else "（仅更新状态，未打扰用户）"
        )
        return f"已上报进度：{data.get('progress')}{tail}"

    err = data.get("error") if isinstance(data, dict) else data
    if status == 404:
        return f"未找到任务或进度接口已关闭（HTTP 404）：{err}"
    return f"进度上报失败（HTTP {status}）：{err}"


@mcp.tool()
async def astrbot_reload_plugin(
    plugin_name: str,
    api_key_file: str = "",
) -> str:
    """定向热重载单个 AstrBot 插件（白名单安全封装，仅暴露单插件 reload）。

    安全边界：
      - 只调用官方 POST /api/v1/plugins/reload 重载指定单个插件；
      - 拒绝空名称、通配符（* / all）或含分隔符的批量参数；
      - 绝不暴露卸载、禁用、启用、安装或整机重启等危险接口。

    需要配置带 plugin 权限的 ASTRBOT_API_KEY（环境变量或 api_key_file）。

    Args:
        plugin_name: 要重载的单个 AstrBot 插件名称/ID（如 'astrbot_plugin_toolbox'）
        api_key_file: 可选密钥文件路径（如 OpenBot Vault 提供的 ASTRBOT_API_KEY 路径）
    """
    name = (plugin_name or "").strip()
    if not name:
        return "plugin_name 不能为空，必须指定单个明确的插件名称。"
    if name.lower() in {"*", "all", "__all__"} or any(
        ch in name for ch in ("*", "?", ",", ";", "/", "\\", " ", "\t", "\n", "\r")
    ):
        return (
            f"安全限制：astrbot_reload_plugin 仅允许定向重载单个插件，"
            f"拒绝通配符或非法插件名：{name!r}。"
        )

    api_key = _read_openapi_key(api_key_file)
    if not api_key:
        return (
            "缺少 ASTRBOT_API_KEY。请在 AstrBot 后台「设置 > OpenAPI」创建勾选 "
            "im + chat + plugin 权限的 API Key，并保存到 OpenBot Vault（名称 ASTRBOT_API_KEY），"
            "或通过 api_key_file 传入密钥文件路径。"
        )

    endpoint = f"{ASTRBOT_BASE_URL}/api/v1/plugins/reload"
    headers = {"Authorization": f"Bearer {api_key}"}
    payload = {"plugin_id": name}
    timeout = aiohttp.ClientTimeout(total=60.0)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(endpoint, headers=headers, json=payload) as resp:
                raw = await resp.text()
                try:
                    body: Any = json.loads(raw) if raw else {}
                except json.JSONDecodeError:
                    body = raw

                if resp.status == 401:
                    return "AstrBot OpenAPI 认证失败（HTTP 401）：请检查 ASTRBOT_API_KEY 是否有效或已撤销。"
                if resp.status == 403:
                    return (
                        "AstrBot OpenAPI 权限不足（HTTP 403）：当前 ASTRBOT_API_KEY 缺少 `plugin` 权限，"
                        "请在 AstrBot 后台新建一把勾选 im + chat + plugin 的密钥并更新到 OpenBot Vault。"
                    )
                if resp.status >= 400:
                    msg = (
                        body.get("message") or body.get("detail") or body
                        if isinstance(body, dict)
                        else str(body)[:400]
                    )
                    return f"重载插件 {name} 失败（HTTP {resp.status}）：{msg}"

                if isinstance(body, dict):
                    if body.get("status") == "error":
                        return f"重载插件 {name} 失败：{body.get('message') or body}"
                    msg = body.get("message") or "重载成功。"
                    return f"插件 {name} 热重载完成：{msg}"
                return f"插件 {name} 热重载完成：{str(body)[:200]}"
    except Exception as exc:  # noqa: BLE001
        return f"调用 AstrBot 插件重载接口失败：{exc}"


if __name__ == "__main__":
    mcp.run(transport="stdio")