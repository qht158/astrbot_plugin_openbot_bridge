"""OpenBot 本地脚本 API 客户端。

负责：
* 连接信息（url / token 文件）按 mtime 缓存，连接失败或 401 时强制重读；
* 429 / 5xx / 瞬时网络错误按退避重试，直到截止时间；
* 智能体列表 30 秒 TTL 缓存；
* 等待回答时自适应退避（15 秒后放慢到上限），并按指纹重新提醒待办事项。
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

import aiohttp

from .utils import (
    CLIENT_MESSAGE_PREFIX,
    as_float,
    as_int,
    backoff_seconds,
    clamp_poll_interval,
    clamp_timeout,
    jitter,
    pending_fingerprint,
    preview,
)

_CLIENT_MESSAGE_PATH = "/v1/agents/{agent_id}/messages"
_DELIVERY_PATH = "/v1/agents/{agent_id}/deliveries/{delivery_id}"
_PENDING_PATH = "/v1/agents/{agent_id}/pending"
_AGENTS_PATH = "/v1/agents"

# 认为“还在跑”的投递状态
_RUNNING_STATES = {"queued", "running", "starting", "pending", "in_progress"}
_DONE_STATES = {
    "completed",
    "complete",
    "done",
    "succeeded",
    "success",
    "failed",
    "error",
    "cancelled",
    "canceled",
    "interrupted",
}
_BAD_STATES = {"failed", "error", "cancelled", "canceled", "interrupted"}


def pending_summary(pending: dict[str, Any]) -> str:
    """把 /pending 返回压成一句人话，供 QQ 里提示用户去处理。"""
    if not isinstance(pending, dict):
        return ""
    parts: list[str] = []
    prompts = pending.get("prompts") or []
    for prompt in prompts:
        if not isinstance(prompt, dict):
            continue
        for question in prompt.get("questions") or []:
            if isinstance(question, dict) and question.get("question"):
                parts.append(f"提问：{preview(str(question.get('question')), 80)}")
    for approval in pending.get("approvals") or []:
        if not isinstance(approval, dict):
            continue
        reason = approval.get("reason") or approval.get("command") or "需要审批"
        parts.append(f"审批：{preview(str(reason), 80)}")
    for takeover in pending.get("browserTakeovers") or []:
        if not isinstance(takeover, dict):
            continue
        reason = takeover.get("reason") or takeover.get("url") or "需要你接管浏览器"
        parts.append(f"接管：{preview(str(reason), 80)}")
    if not parts:
        return "智能体在等你处理"
    head = "；".join(parts[:3])
    if len(parts) > 3:
        head += f" 等 {len(parts)} 项"
    return head


class OpenBotClient:
    """对 OpenBot 本地 HTTP 接口的薄封装。"""

    def __init__(
        self,
        automation_dir: Callable[[], Path],
        cfg: Callable[[str, str, Any], Any],
        *,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self._automation_dir_fn = automation_dir
        self._cfg = cfg
        self._session = session
        self._owns_session = session is None

        self._url = ""
        self._token = ""
        self._url_stamp: int | None = None
        self._token_stamp: int | None = None

        self._agents: list[dict[str, Any]] = []
        self._agents_at = 0.0

        self.last_error = ""

    # ------------------------------------------------------------------
    # 会话
    # ------------------------------------------------------------------
    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is not None and not self._session.closed:
            return self._session
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60.0),
        )
        self._owns_session = True
        return self._session

    async def close(self) -> None:
        session = self._session
        if session is None:
            return
        if not self._owns_session:
            # 外部注入的 session 归调用方所有，不代为关闭
            return
        self._session = None
        if session.closed:
            return
        try:
            await session.close()
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------------
    # 连接信息
    # ------------------------------------------------------------------
    def _read_text(self, path: Path) -> str:
        try:
            return path.read_text(encoding="utf-8").strip()
        except OSError:
            return ""

    def _connection(self, force: bool = False) -> tuple[str, str]:
        """读取 url / token，按 mtime 缓存；force=True 强制重读。"""
        base_dir = Path(self._automation_dir_fn())
        url_file = base_dir / "url"
        token_file = base_dir / "token"

        if force:
            self._url_stamp = None
            self._token_stamp = None

        try:
            stamp = url_file.stat().st_mtime_ns
        except OSError as exc:
            raise FileNotFoundError(
                f"找不到 OpenBot 连接文件：{url_file}（请确认 OpenBot 桌面端已启动）"
            ) from exc
        if force or self._url_stamp != stamp or not self._url:
            value = self._read_text(url_file)
            if not value:
                raise RuntimeError(f"OpenBot 连接地址为空：{url_file}")
            self._url = value.rstrip("/")
            self._url_stamp = stamp

        try:
            token_stamp = token_file.stat().st_mtime_ns
        except OSError as exc:
            raise FileNotFoundError(f"找不到 OpenBot 访问令牌：{token_file}") from exc
        if force or self._token_stamp != token_stamp or not self._token:
            value = self._read_text(token_file)
            if not value:
                raise RuntimeError(f"OpenBot 访问令牌为空：{token_file}")
            self._token = value
            self._token_stamp = token_stamp

        return self._url, self._token

    def connection_info(self) -> dict[str, Any]:
        """供 /health 与 /ask diag 使用，绝不返回 token。"""
        base_dir = Path(self._automation_dir_fn())
        url_file = base_dir / "url"
        token_file = base_dir / "token"
        try:
            url_exists = url_file.is_file() and url_file.stat().st_size > 0
        except OSError:
            url_exists = False
        try:
            token_exists = token_file.is_file() and token_file.stat().st_size > 0
        except OSError:
            token_exists = False
        return {
            "base_url": self._url,
            "token_loaded": bool(self._token),
            "url_file_exists": url_exists,
            "token_file_exists": token_exists,
            "automation_dir": str(base_dir),
        }

    def invalidate(self) -> None:
        self._url_stamp = None
        self._token_stamp = None

    # ------------------------------------------------------------------
    # 底层请求
    # ------------------------------------------------------------------
    async def request(
        self,
        method: str,
        path: str,
        json_body: Any = None,
        *,
        deadline: float | None = None,
        attempts: int = 5,
    ) -> tuple[int, Any]:
        """发请求并返回 (status, 解析后的 body)。

        429 / 5xx / 连接错误会退避重试；401 会先强制重读 token 再试一次。
        """
        session = await self._get_session()
        last_error = ""
        force_reconnect = False

        for attempt in range(1, max(1, attempts) + 1):
            # 截止时间要管住单次请求和退避，否则总预算会被 60 秒会话超时 + 退避拖穿
            request_timeout: aiohttp.ClientTimeout | None = None
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"OpenBot 请求已超过总预算：{last_error or path}")
                request_timeout = aiohttp.ClientTimeout(total=max(0.5, remaining))

            try:
                base_url, token = self._connection(force=force_reconnect)
                force_reconnect = False
            except (FileNotFoundError, RuntimeError) as exc:
                last_error = str(exc)
                # 连接文件缺失属于配置问题，重试也没有意义
                raise RuntimeError(last_error) from exc

            status = 0
            body_text = ""
            try:
                async with session.request(
                    method,
                    f"{base_url}{path}",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Accept": "application/json",
                    },
                    json=json_body,
                    timeout=request_timeout,
                ) as response:
                    status = response.status
                    body_text = await response.text()
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_error = f"{exc.__class__.__name__}: {exc}"
                self.last_error = last_error
                if attempt >= attempts or self._expired(deadline):
                    raise RuntimeError(f"连不上 OpenBot 本机接口：{last_error}") from exc
                if attempt == 1:
                    self.invalidate()
                await self._sleep_within(backoff_seconds(attempt), deadline)
                continue

            if status == 401 and attempt < attempts:
                self.last_error = "HTTP 401（令牌可能已更换，重读连接文件）"
                self.invalidate()
                force_reconnect = True
                await self._sleep_within(0.2, deadline)
                continue

            if (status == 429 or 500 <= status < 600) and attempt < attempts:
                self.last_error = f"HTTP {status}"
                if self._expired(deadline):
                    return status, self._parse(body_text)
                await self._sleep_within(backoff_seconds(attempt), deadline)
                continue

            if status >= 400:
                self.last_error = f"HTTP {status}"
            else:
                self.last_error = ""
            return status, self._parse(body_text)

        raise RuntimeError(f"OpenBot 请求失败：{last_error or '未知错误'}")

    @staticmethod
    def _parse(body_text: str) -> Any:
        if not body_text:
            return None
        try:
            return json.loads(body_text)
        except json.JSONDecodeError:
            return body_text

    @staticmethod
    def _expired(deadline: float | None) -> bool:
        return deadline is not None and time.monotonic() >= deadline

    @staticmethod
    async def _sleep_within(seconds: float, deadline: float | None) -> None:
        """退避等待，但绝不超过总预算。"""
        if deadline is None:
            await asyncio.sleep(seconds)
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        await asyncio.sleep(min(seconds, remaining))

    # ------------------------------------------------------------------
    # 智能体
    # ------------------------------------------------------------------
    async def list_agents(self, force_refresh: bool = False) -> list[dict[str, Any]]:
        ttl = max(0.0, as_float(self._cfg("openbot", "agents_cache_seconds", 30), 30.0))
        now = time.monotonic()
        if not force_refresh and self._agents and now - self._agents_at < ttl:
            return list(self._agents)

        status, data = await self.request("GET", _AGENTS_PATH)
        if status != 200:
            raise RuntimeError(f"读取智能体列表失败（HTTP {status}）")
        agents = data.get("agents") if isinstance(data, dict) else data
        if not isinstance(agents, list):
            agents = []
        clean: list[dict[str, Any]] = []
        for item in agents:
            if isinstance(item, dict) and item.get("id"):
                clean.append(item)
        self._agents = clean
        self._agents_at = now
        return list(clean)

    def cached_agents(self) -> list[dict[str, Any]]:
        return list(self._agents)

    async def find_agent(self, name: str) -> dict[str, Any] | None:
        """按名称（精确/包含）找智能体，供 target_agent 默认值缺失时自动选择。"""
        want = str(name or "").strip().lower()
        if not want:
            return None
        agents = await self.list_agents()
        for agent in agents:
            if str(agent.get("name") or "").strip().lower() == want:
                return agent
        for agent in agents:
            if want in str(agent.get("name") or "").strip().lower():
                return agent
        return None

    # ------------------------------------------------------------------
    # 投递与状态
    # ------------------------------------------------------------------
    async def send_message(self, agent_id: str, text: str) -> str:
        path = _CLIENT_MESSAGE_PATH.format(agent_id=quote(str(agent_id), safe=""))
        payload = {
            "text": text,
            "clientMessageId": f"{CLIENT_MESSAGE_PREFIX}-{uuid.uuid4().hex[:16]}",
        }
        status, data = await self.request("POST", path, payload)
        if not (200 <= status < 300):
            raise RuntimeError(f"投递失败（HTTP {status}）：{preview(str(data), 300)}")

        deliveries = data.get("deliveries") if isinstance(data, dict) else None
        if isinstance(deliveries, list):
            for item in deliveries:
                if isinstance(item, dict) and item.get("recipientAgentId") == agent_id and item.get("id"):
                    return str(item["id"])
            for item in deliveries:
                if isinstance(item, dict) and item.get("id"):
                    return str(item["id"])
        if isinstance(data, dict):
            direct = data.get("deliveryId") or data.get("delivery_id")
            if direct:
                return str(direct)
        raise RuntimeError(f"OpenBot 没有返回投递 ID：{preview(str(data), 300)}")

    async def get_pending(self, agent_id: str, *, deadline: float | None = None) -> dict[str, Any]:
        path = _PENDING_PATH.format(agent_id=quote(str(agent_id), safe=""))
        status, data = await self.request("GET", path, deadline=deadline)
        if status != 200 or not isinstance(data, dict):
            return {}
        return data

    async def get_pending_checked(
        self, agent_id: str, *, deadline: float | None = None
    ) -> tuple[bool, dict[str, Any]]:
        """探测待办项，同时告诉调用方“到底连没连上”。

        get_pending() 把 404 / 连不上都压成 {}，面板不能把它当成“空闲可用”。
        """
        path = _PENDING_PATH.format(agent_id=quote(str(agent_id), safe=""))
        try:
            status, data = await self.request("GET", path, deadline=deadline, attempts=2)
        except Exception:  # noqa: BLE001
            return False, {}
        if status != 200 or not isinstance(data, dict):
            return False, {}
        return True, data

    async def interrupt_delivery(self, agent_id: str, delivery_id: str) -> bool:
        """请求 OpenBot 停止某次投递；旧版本没有该接口时安静返回 False。"""
        path = (
            _DELIVERY_PATH.format(
                agent_id=quote(str(agent_id), safe=""),
                delivery_id=quote(str(delivery_id), safe=""),
            )
            + "/interrupt"
        )
        try:
            status, _ = await self.request("POST", path, {"reason": "astrbot bridge cancel"}, attempts=1)
        except Exception:  # noqa: BLE001
            return False
        return status in (200, 202, 204)

    async def await_answer(
        self,
        agent_id: str,
        delivery_id: str,
        *,
        on_pending: Callable[[str], Any] | None = None,
        timeout: float | None = None,
        poll_interval: float | None = None,
        poll_interval_max: float | None = None,
        pending_every: int | None = None,
    ) -> str:
        """轮询直到拿到回答；超时抛 TimeoutError（调用方决定是否转入后台继续等）。"""
        timeout = clamp_timeout(
            timeout if timeout is not None else self._cfg("openbot", "timeout_seconds", 600),
            600.0,
        )
        interval = clamp_poll_interval(
            poll_interval if poll_interval is not None else self._cfg("openbot", "poll_interval", 1.5),
            1.5,
        )
        max_interval = clamp_poll_interval(
            poll_interval_max
            if poll_interval_max is not None
            else self._cfg("openbot", "poll_interval_max", 5.0),
            5.0,
        )
        max_interval = max(interval, min(max_interval, 60.0))
        probe_every = max(
            1, as_int(pending_every, as_int(self._cfg("openbot", "poll_pending_every", 4), 4))
        )

        started = time.monotonic()
        deadline = started + timeout
        path = _DELIVERY_PATH.format(
            agent_id=quote(str(agent_id), safe=""),
            delivery_id=quote(str(delivery_id), safe=""),
        )
        polls = 0
        last_fingerprint = ""

        while time.monotonic() < deadline:
            try:
                status, data = await self.request("GET", path, deadline=deadline)
            except TimeoutError:
                # 总预算已用尽：交给下面统一的超时提示
                break
            if status == 404:
                raise RuntimeError(f"投递记录已不存在（delivery {delivery_id[:8]}）")
            if status != 200:
                raise RuntimeError(f"查询回答失败（HTTP {status}）")

            state = ""
            answer = ""
            if isinstance(data, dict):
                delivery = data.get("delivery") if isinstance(data.get("delivery"), dict) else data
                state = str(delivery.get("status") or delivery.get("state") or "").lower()
                answer = str(
                    delivery.get("answer")
                    or delivery.get("text")
                    or delivery.get("result")
                    or delivery.get("reply")
                    or ""
                )
                error = delivery.get("error")
            else:
                error = None

            if state in _BAD_STATES:
                raise RuntimeError(f"OpenBot 这一轮没有完成（{state}）：{error or '没有更多细节'}")

            if answer:
                return answer
            if state in _DONE_STATES and not answer:
                return ""

            polls += 1
            if state in _RUNNING_STATES and polls % probe_every == 0 and on_pending is not None:
                try:
                    pending = await self.get_pending(agent_id, deadline=deadline)
                except Exception:  # noqa: BLE001
                    pending = {}
                fingerprint = pending_fingerprint(pending)
                if fingerprint and fingerprint != last_fingerprint:
                    last_fingerprint = fingerprint
                    summary = pending_summary(pending)
                    if summary:
                        try:
                            result = on_pending(summary)
                            if asyncio.iscoroutine(result):
                                await result
                        except Exception:  # noqa: BLE001
                            pass

            if time.monotonic() - started > 15.0:
                interval = min(max_interval, interval * 1.6)
            await asyncio.sleep(interval * jitter())

        raise TimeoutError(
            f"等待 OpenBot 回答超过 {int(timeout)} 秒，这轮可能还在跑。"
        )
