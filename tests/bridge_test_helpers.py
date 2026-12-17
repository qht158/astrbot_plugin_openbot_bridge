"""Reusable doubles and helpers for openbot_bridge v1.5.1 regression tests."""

from __future__ import annotations

import socket
import sys
from pathlib import Path
from typing import Any

PLUGIN_DIR = Path(__file__).resolve().parent.parent
WORKSPACE_PARENT = PLUGIN_DIR.parent
if str(WORKSPACE_PARENT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_PARENT))

from astrbot_plugin_openbot_bridge.main import OpenBotBridgePlugin  # noqa: E402


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class FakeContext:
    def __init__(self, tool_manager: Any = None) -> None:
        self.sent: list[tuple[str, Any]] = []
        self._tool_manager = tool_manager

    async def send_message(self, umo: str, chain: Any) -> None:
        self.sent.append((umo, chain))

    def get_llm_tool_manager(self) -> Any:
        return self._tool_manager


class FakeMessageObj:
    def __init__(self, components: list[Any] | None = None) -> None:
        self.message = list(components or [])


class FakeEvent:
    def __init__(
        self,
        *,
        umo: str = "aiocqhttp:FriendMessage:10001",
        sender_id: str = "10001",
        sender_name: str = "测试用户",
        admin: bool = True,
        private: bool = True,
        text: str = "",
        components: list[Any] | None = None,
        wake_up: bool = False,
        self_id: str = "999999",
    ) -> None:
        self.unified_msg_origin = umo
        self._sender_id = sender_id
        self._sender_name = sender_name
        self._admin = admin
        self._private = private
        self._text = text
        self._wake_up = wake_up
        self._self_id = self_id
        self.message_obj = FakeMessageObj(components)
        self.sent_results: list[Any] = []
        self.stopped = False
        self._result: Any = None

    def is_admin(self) -> bool:
        return self._admin

    def is_private_chat(self) -> bool:
        return self._private

    def is_wake_up(self) -> bool:
        return self._wake_up

    def get_self_id(self) -> str:
        return self._self_id

    def get_sender_id(self) -> str:
        return self._sender_id

    def get_sender_name(self) -> str:
        return self._sender_name

    def get_message_str(self) -> str:
        return self._text

    def stop_event(self) -> None:
        self.stopped = True

    def plain_result(self, text: str) -> str:
        return text

    async def send(self, result: Any) -> None:
        self.sent_results.append(result)

    def set_result(self, result: Any) -> None:
        self._result = result

    def get_result(self) -> Any:
        return self._result


class _FakeImageSeg:
    def __init__(self, path: str) -> None:
        self._path = path

    async def convert_to_file_path(self) -> str:
        return self._path


Image = type("Image", (_FakeImageSeg,), {})


class _FakeFileSeg:
    def __init__(self, name: str, path: str) -> None:
        self.name = name
        self._path = path
        self.file_ = path

    async def get_file(self) -> str:
        return self._path


File = type("File", (_FakeFileSeg,), {})


class _FakeAtSeg:
    def __init__(self, qq: str) -> None:
        self.qq = qq


At = type("At", (_FakeAtSeg,), {})


def make_plugin(
    config: dict[str, Any] | None = None,
    *,
    tool_manager: Any = None,
) -> tuple[OpenBotBridgePlugin, FakeContext]:
    cfg: dict[str, Any] = {
        "openbot": {
            "timeout_seconds": 30,
            "timeout_grace_seconds": 30,
            "poll_interval": 0.5,
            "poll_interval_max": 1.0,
            "agents_cache_seconds": 30,
        },
        "bridge_general": {
            "only_admin": True,
            "target_agent": "",
            "max_all_targets": 3,
            "dedup_window_seconds": 45,
            "max_concurrent_per_umo": 3,
            "user_cooldown_seconds": 0,
            "forward_all": False,
            "forward_umos": [],
            "forward_group_require_at": True,
        },
        "subagent": {
            "enable_subagent_tools": True,
            "sync_timeout_seconds": 15,
            "sync_hard_cap_seconds": 100,
        },
        "callback": {
            "enable_tool_callback": False,
            "port": find_free_port(),
            "allow_management_ops": True,
            "require_delete_confirm": True,
            "event_ttl_seconds": 600,
            "tool_call_timeout_seconds": 30,
        },
    }
    if config:
        for group, values in config.items():
            if isinstance(values, dict) and isinstance(cfg.get(group), dict):
                cfg[group].update(values)
            else:
                cfg[group] = values
    ctx = FakeContext(tool_manager=tool_manager)
    plugin = OpenBotBridgePlugin(ctx, cfg)
    return plugin, ctx
