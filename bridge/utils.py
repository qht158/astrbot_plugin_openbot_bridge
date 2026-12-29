"""通用工具：文本围栏切分、配置钳制、待办指纹、路径探测、结构化日志与审计。

设计约束：
* 任何函数都不记录 token / 密钥，审计只保留参数键名与不可逆摘要。
* 日志写入失败绝不影响主流程（统一 try/except 吞掉并仅保留内存状态）。
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

PLUGIN_NAME = "astrbot_plugin_openbot_bridge"
CLIENT_MESSAGE_PREFIX = "astrbot-bridge"
VERSION = "1.8.3"

# 回传投递方式：
#   relay  私信唤醒宿主主代理（宿主主代理），由她用自己的口吻转述给用户
#   direct 插件直接把文字发到会话（v1.5.x 行为，完全向后兼容）
#   silent 只写对话上下文，不给用户发任何消息
VALID_DELIVERY_MODES = ("relay", "direct", "silent")

# 单条消息最大字数，超过就分段发（QQ 等平台有单条长度限制）
MAX_CHUNK_SIZE = 1800

# 代码块围栏
FENCE_TOKEN = "```"

# 参数键名命中即视为敏感，审计只记键名不记值
_SENSITIVE_KEY_HINTS = (
    "token",
    "key",
    "secret",
    "password",
    "passwd",
    "authorization",
    "cookie",
    "session",
)


# ----------------------------------------------------------------------
# 路径探测
# ----------------------------------------------------------------------
def _default_automation_dir() -> Path:
    """OpenBot 本地脚本 API 的连接信息目录。"""
    override = os.environ.get("OPENBOT_AUTOMATION_DIR")
    if override:
        return Path(override)
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "OpenBot" / "automation"
    return Path.home() / ".config" / "OpenBot" / "automation"


def _default_callback_dir() -> Path:
    """反向工具回调服务的连接信息目录（仅本机读写）。"""
    override = os.environ.get("OPENBOT_ASTRBOT_CALLBACK_DIR")
    if override:
        return Path(override)
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "OpenBot" / "astrbot_callback"
    return Path.home() / ".config" / "OpenBot" / "astrbot_callback"


def _astrbot_data_root() -> Path:
    """探测 AstrBot 的数据根目录，失败时退回用户目录下的 .astrbot。"""
    try:
        from astrbot.core.utils.astrbot_path import get_astrbot_data_path

        return Path(get_astrbot_data_path())
    except Exception:  # noqa: BLE001 - 兼容测试环境与旧版本
        pass
    env_root = os.environ.get("ASTRBOT_DATA_DIR")
    if env_root:
        return Path(env_root)
    return Path.home() / ".astrbot" / "data"


def plugin_data_dir() -> Path:
    """本插件的持久化目录，可用 OPENBOT_BRIDGE_DATA_DIR 覆盖（测试用）。"""
    override = os.environ.get("OPENBOT_BRIDGE_DATA_DIR")
    if override:
        root = Path(override)
    else:
        root = _astrbot_data_root() / "plugin_data" / PLUGIN_NAME
    try:
        root.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    return root


def logs_dir() -> Path:
    path = plugin_data_dir() / "logs"
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    return path


def backups_dir() -> Path:
    path = plugin_data_dir() / "backups"
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    return path


# ----------------------------------------------------------------------
# 配置严格解析（绝不吞掉合法的 0，也绝不把 "false" 当成 True）
# ----------------------------------------------------------------------
_TRUE_TEXT = {"1", "true", "yes", "on", "y", "t", "是", "开"}
_FALSE_TEXT = {"0", "false", "no", "off", "n", "f", "否", "关"}


def as_bool(value: Any, default: bool = False) -> bool:
    """严格解析布尔值。

    绝不能用 bool()：bool("false") 是 True，会把配置/请求体里的假值当真值放行。
    None 与无法识别的文本退回 default。
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if not text:
        return default
    if text in _TRUE_TEXT:
        return True
    if text in _FALSE_TEXT:
        return False
    return default


def as_int(value: Any, default: int = 0) -> int:
    """严格解析整数：合法的 0 必须原样保留（不能被 `or 默认值` 吞掉）。"""
    if value is None:
        return default
    if isinstance(value, bool):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError):
        pass
    try:
        return int(float(str(value).strip()))
    except (TypeError, ValueError):
        return default


def as_float(value: Any, default: float = 0.0) -> float:
    """严格解析浮点数：合法的 0.0 必须原样保留，NaN / inf 退回 default。"""
    if value is None:
        return default
    if isinstance(value, bool):
        return float(value)
    try:
        out = float(str(value).strip()) if isinstance(value, str) else float(value)
    except (TypeError, ValueError):
        return default
    if out != out or out in (float("inf"), float("-inf")):
        return default
    return out


# ----------------------------------------------------------------------
# 配置下界钳制
# ----------------------------------------------------------------------
def _to_float(value: Any, default: float) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    if out != out or out in (float("inf"), float("-inf")):  # NaN / inf
        return default
    return out


def clamp_value(value: Any, default: float, minimum: float, maximum: float | None = None) -> float:
    """把配置值钳制到 [minimum, maximum]，非法值退回默认值。"""
    out = _to_float(value, default)
    if out < minimum:
        out = minimum
    if maximum is not None and out > maximum:
        out = maximum
    return out


def clamp_int(value: Any, default: int, minimum: int, maximum: int) -> int:
    """把整数配置钳制到 [minimum, maximum]，非法值退回默认值。"""
    try:
        out = int(value)
    except (TypeError, ValueError):
        out = int(default)
    return max(minimum, min(maximum, out))


def clamp_poll_interval(value: Any, default: float = 1.5) -> float:
    """轮询间隔不得低于 0.5 秒，避免忙循环打满本机接口。"""
    return clamp_value(value, default, 0.5, 60.0)


def clamp_timeout(value: Any, default: float = 600.0) -> float:
    """等待回答超时不得低于 10 秒，避免配置成 0 立刻失败。"""
    return clamp_value(value, default, 10.0, 86400.0)


def clamp_sync_hard_cap(value: Any, default: float = 100.0) -> float:
    """同步等待硬上限（绕开 AstrBot 工具 120 秒超时），不得低于 10 秒。"""
    return clamp_value(value, default, 10.0, 120.0)


def clamp_sync_context_chars(value: Any, default: int = 2000) -> int:
    """单次写入对话上下文的最大字符数，钳制在 200~8000。"""
    out = clamp_value(value, float(default), 200.0, 8000.0)
    return int(out)


def normalize_delivery_mode(value: Any, default: str = "direct") -> str:
    """把投递方式规整成合法值；非法值退回 default（default 也非法时用 direct）。"""
    text = str(value or "").strip().lower()
    if text in VALID_DELIVERY_MODES:
        return text
    fallback = str(default or "").strip().lower()
    return fallback if fallback in VALID_DELIVERY_MODES else "direct"


def clamp_relay_max_chars(value: Any, default: int = 4000) -> int:
    """私信唤醒时报告正文的最大字符数，钳制在 200~16000。"""
    out = clamp_value(value, float(default), 200.0, 16000.0)
    return int(out)


def clamp_relay_timeout(value: Any, default: float = 120.0) -> float:
    """私信唤醒一轮最长等待秒数，钳制在 15~600。"""
    return clamp_value(value, default, 15.0, 600.0)


def format_context_snippet(text: str, max_chars: int) -> str:
    """按上限截断上下文文本，超长时补一句总字数提示。"""
    body = str(text or "").strip()
    limit = max(1, int(max_chars))
    if len(body) <= limit:
        return body
    return f"{body[:limit].rstrip()}…（完整内容已发给用户，共 {len(body)} 字）"


# AstrBot v4.30+ 的冲突异常；旧版或纯测试环境导入失败时按类名匹配兜底
try:  # pragma: no cover - 取决于宿主版本
    from astrbot.core.db.conversation import ConversationConflictError
except Exception:  # noqa: BLE001
    ConversationConflictError = None  # type: ignore[assignment,misc]

try:  # pragma: no cover - 部分宿主把异常再导出一次到 conversation_mgr
    from astrbot.core.conversation_mgr import ConversationConflictError as _CCE_ALIAS
except Exception:  # noqa: BLE001
    _CCE_ALIAS = None  # type: ignore[assignment,misc]


def is_conversation_conflict(exc: BaseException) -> bool:
    """判断异常是否为对话版本冲突（同时兼容按类名匹配）。"""
    for klass in (ConversationConflictError, _CCE_ALIAS):
        if klass is not None and isinstance(exc, klass):
            return True
    return any(cls.__name__ == "ConversationConflictError" for cls in type(exc).__mro__)


# ----------------------------------------------------------------------
# 代码块围栏感知的文本切分
# ----------------------------------------------------------------------
def _fence_tag(line: str) -> str | None:
    """识别 ``` 围栏行，返回语言标记（无语言为空串），非围栏行返回 None。"""
    stripped = line.strip()
    if not stripped.startswith(FENCE_TOKEN):
        return None
    tag = stripped[len(FENCE_TOKEN) :].strip()
    return tag.split()[0] if tag else ""


def _scan_cut(text: str, limit: int) -> tuple[int, bool, str]:
    """找出不超过 limit 的最佳切分点。

    返回 (切分点, 该点是否仍在代码块内, 当前代码块语言)。
    优先选代码块之外的换行处；实在找不到就在块内硬切，由调用方补闭合围栏。
    """
    in_fence = False
    lang = ""
    last_safe = -1
    pos = 0
    for line in text.split("\n"):
        end = pos + len(line)
        tag = _fence_tag(line)
        if tag is not None:
            if not in_fence:
                in_fence, lang = True, tag
            else:
                in_fence, lang = False, ""
        if end >= limit:
            break
        if not in_fence:
            last_safe = end
        pos = end + 1

    if last_safe > max(limit // 3, 0):
        return last_safe, False, ""

    # 块内硬切：优先退到 limit 前最近的换行处，避免把单行代码拦腰劈断
    cut_at = limit
    nl = text.rfind("\n", max(limit // 3, 0), limit)
    if nl > max(limit // 3, 0):
        cut_at = nl
    in_fence_at = False
    lang_at = ""
    for line in text[:cut_at].split("\n"):
        tag = _fence_tag(line)
        if tag is not None:
            if not in_fence_at:
                in_fence_at, lang_at = True, tag
            else:
                in_fence_at, lang_at = False, ""
    return cut_at, in_fence_at, lang_at


def split_text(text: str, limit: int = MAX_CHUNK_SIZE) -> list[str]:
    """把长文本按上限切块，尽量在代码块外部的换行处断开。

    若单个代码块本身超长，则在分块结尾补 ``` 闭合，下一块开头重新 ```lang 打开，
    避免 QQ 等平台里代码块被拦腰斩断后排版全乱。
    """
    text = (text or "").strip()
    if not text:
        return []
    limit = max(200, int(limit or MAX_CHUNK_SIZE))
    if len(text) <= limit:
        return [text]

    # 预留补围栏的余量
    budget = limit - 6
    chunks: list[str] = []
    rest = text
    while rest:
        if len(rest) <= limit:
            chunks.append(rest)
            break
        cut, in_fence, lang = _scan_cut(rest, budget)
        if cut <= 0:
            cut = budget
        piece = rest[:cut].rstrip()
        rest = rest[cut:].lstrip("\n")
        if in_fence:
            if piece:
                piece = f"{piece}\n{FENCE_TOKEN}"
            rest = f"{FENCE_TOKEN}{lang}\n{rest}"
        if not piece:
            # 极端输入保护：强制按 budget 切片，绝不空转
            piece = rest[:budget]
            rest = rest[budget:]
        chunks.append(piece)
    return [chunk for chunk in chunks if chunk]


# ----------------------------------------------------------------------
# 指纹与摘要
# ----------------------------------------------------------------------
def pending_fingerprint(pending: dict[str, Any]) -> str:
    """把待办事项（提问/审批/浏览器接管）压成稳定短指纹。

    指纹变化才重新提醒用户，避免一次性布尔开关导致第二次审批永远不提醒。
    """
    if not isinstance(pending, dict):
        return ""
    items: list[str] = []
    for prompt in pending.get("prompts") or []:
        if not isinstance(prompt, dict):
            continue
        for question in prompt.get("questions") or []:
            if not isinstance(question, dict):
                continue
            items.append(
                "q|{}|{}".format(
                    str(question.get("id") or ""),
                    str(question.get("question") or ""),
                )
            )
    for approval in pending.get("approvals") or []:
        if not isinstance(approval, dict):
            continue
        items.append(
            "a|{}|{}|{}".format(
                str(approval.get("id") or ""),
                str(approval.get("reason") or approval.get("command") or ""),
                str(approval.get("scope") or ""),
            )
        )
    for takeover in pending.get("browserTakeovers") or []:
        if not isinstance(takeover, dict):
            continue
        items.append(
            "t|{}|{}".format(
                str(takeover.get("id") or ""),
                str(takeover.get("reason") or takeover.get("url") or ""),
            )
        )
    if not items:
        return ""
    blob = "\n".join(sorted(items))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:12]


def text_hash(text: str) -> str:
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()[:16]


def short_id(length: int = 4) -> str:
    """生成短任务号（十六进制），用于回显给用户。"""
    return os.urandom(length).hex()


def preview(text: str, limit: int = 120) -> str:
    clean = " ".join(str(text or "").split())
    return clean[:limit] + ("…" if len(clean) > limit else "")


def is_sensitive_key(key: str) -> bool:
    low = str(key or "").lower()
    return any(hint in low for hint in _SENSITIVE_KEY_HINTS)


def params_digest(params: Any) -> str:
    """参数摘要：只做不可逆哈希，敏感键的值也一并哈希，无法还原。"""
    try:
        blob = json.dumps(params or {}, ensure_ascii=False, sort_keys=True, default=str)
    except Exception:  # noqa: BLE001
        blob = str(params)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


# ----------------------------------------------------------------------
# JSONL 日志与审计（按天轮转）
# ----------------------------------------------------------------------
_rotate_state: dict[str, str] = {}
_rotate_lock = threading.Lock()


def _today() -> str:
    return datetime.now().strftime("%Y%m%d")


def _rotate(path: Path) -> None:
    """跨天时把昨天的文件改名归档，今天的仍写原文件名。"""
    today = _today()
    key = str(path)
    with _rotate_lock:
        previous = _rotate_state.get(key)
        if previous and previous != today and path.exists():
            try:
                path.replace(path.with_name(f"{path.stem}-{previous}{path.suffix}"))
            except OSError:
                pass
        _rotate_state[key] = today


def jsonl_append(path: Path, payload: dict[str, Any]) -> None:
    """追加一行 JSONL，任何失败静默忽略。"""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        _rotate(path)
        line = json.dumps(payload, ensure_ascii=False, default=str)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
    except Exception:  # noqa: BLE001
        pass


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def bridge_log(level: str, message: str, **fields: Any) -> None:
    """结构化运行日志（不含任何密钥）。"""
    payload: dict[str, Any] = {
        "ts": now_iso(),
        "level": level,
        "message": str(message),
    }
    for key, value in fields.items():
        if is_sensitive_key(key):
            continue
        payload[str(key)] = value
    jsonl_append(logs_dir() / "bridge.jsonl", payload)


def audit_log(
    action: str,
    target: str = "",
    params: Any = None,
    status: str = "ok",
    elapsed_ms: float | None = None,
    source: str = "callback",
) -> None:
    """写一条审计记录：动作、目标、参数键名与摘要、状态、耗时，绝不落密钥。"""
    keys: list[str] = []
    if isinstance(params, dict):
        keys = sorted(str(k) for k in params.keys())
    payload: dict[str, Any] = {
        "ts": now_iso(),
        "source": source,
        "action": str(action),
        "target": str(target or "")[:200],
        "param_keys": keys,
        "param_digest": params_digest(params),
        "status": str(status),
    }
    if elapsed_ms is not None:
        payload["elapsed_ms"] = round(float(elapsed_ms), 1)
    jsonl_append(logs_dir() / "audit.jsonl", payload)


def recent_audit(limit: int = 10) -> list[dict[str, Any]]:
    """读取最近若干条审计记录，供 /ask diag 使用。"""
    path = logs_dir() / "audit.jsonl"
    if not path.exists() or limit <= 0:
        return []
    try:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            lines = handle.readlines()[-limit:]
    except OSError:
        return []
    out: list[dict[str, Any]] = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict):
            out.append(item)
    return out


def jitter(ratio: float = 0.15) -> float:
    """±ratio 抖动，避免多任务同一时刻打同一个接口。"""
    return random.uniform(1.0 - ratio, 1.0 + ratio)


def backoff_seconds(attempt: int, base: float = 0.4, cap: float = 5.0) -> float:
    return min(cap, base * (2 ** max(0, attempt - 1))) * jitter()


def uptime_text(seconds: float) -> str:
    seconds = max(0, int(seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    if days:
        return f"{days} 天 {hours} 小时"
    if hours:
        return f"{hours} 小时 {minutes} 分"
    if minutes:
        return f"{minutes} 分 {secs} 秒"
    return f"{secs} 秒"


def monotonic_left(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    return max(0.0, deadline - time.monotonic())
