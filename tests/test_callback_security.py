"""Tests for bridge/callback.py security, endpoints, skill safety, and cleanup."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import aiohttp
import pytest

from astrbot_plugin_openbot_bridge.bridge import callback as callback_mod
from astrbot_plugin_openbot_bridge.bridge.utils import VERSION
from bridge_test_helpers import FakeEvent, find_free_port, make_plugin


class FakeTool:
    def __init__(self, name: str, handler: Any, *, active: bool = True) -> None:
        self.name = name
        self.handler = handler
        self.active = active
        self.description = f"Fake tool {name}"
        self.parameters = {"type": "object", "properties": {}}


class FakeMCPManager:
    def __init__(self) -> None:
        self.func_list: list[Any] = []
        self.mcp_server_runtime_view: dict[str, Any] = {}
        self.cfg: dict[str, Any] = {
            "mcpServers": {
                "good_srv": {"command": "python", "args": ["srv.py"], "active": True},
                "self_srv": {"command": "python", "args": ["astrbot_mcp_server.py"], "active": False},
            }
        }
        self.saved = 0
        self.test_calls: list[dict[str, Any]] = []
        self.enable_calls: list[str] = []

    def load_mcp_config(self) -> dict[str, Any]:
        return self.cfg

    def save_mcp_config(self, doc: dict[str, Any]) -> None:
        self.cfg = doc
        self.saved += 1

    async def test_mcp_server_connection(self, cfg: dict[str, Any]) -> list[str]:
        self.test_calls.append(dict(cfg))
        return ["ping_tool"]

    async def enable_mcp_server(self, name: str, cfg: dict[str, Any]) -> None:
        self.enable_calls.append(name)
        self.mcp_server_runtime_view[name] = {"active": True}

    async def disable_mcp_server(self, name: str) -> None:
        self.mcp_server_runtime_view.pop(name, None)


class FakeSkillManager:
    def __init__(self, skills_root: Path) -> None:
        self.root = skills_root
        self.active_map: dict[str, bool] = {}

    def list_skills(
        self,
        *,
        active_only: bool = False,
        runtime: str = "local",
        include_same_names: bool = False,
    ) -> list[Any]:
        items: list[Any] = []
        if not self.root.exists():
            return items
        for child in sorted(self.root.iterdir()):
            md = child / "SKILL.md"
            if child.is_dir() and md.is_file():
                active = self.active_map.get(child.name, True)
                if active_only and not active:
                    continue
                items.append(
                    SimpleNamespace(
                        name=child.name,
                        description=f"desc {child.name}",
                        active=active,
                        source_type="local_only",
                        source_label="local",
                        readonly=False,
                        preset=False,
                        plugin_name="",
                        path=str(md),
                    )
                )
        return items

    def set_skill_active(self, name: str, active: bool) -> None:
        self.active_map[name] = bool(active)

    def delete_skill(self, name: str) -> None:
        import shutil

        target = self.root / name
        if target.exists():
            shutil.rmtree(target)


@pytest.mark.asyncio
async def test_callback_host_auth_health_im_send_and_event_isolation(
    isolate_bridge_dirs: dict[str, Path],
    tmp_path: Path,
) -> None:
    captured_events: list[Any] = []

    async def inspect_event_tool(event: Any, note: str = "") -> str:
        captured_events.append(event)
        return f"umo={event.unified_msg_origin}|admin={event.is_admin()}|note={note}"

    mgr = FakeMCPManager()
    mgr.func_list.append(FakeTool("inspect_event", inspect_event_tool))

    plugin, ctx = make_plugin(
        {"callback": {"enable_tool_callback": True, "port": find_free_port()}},
        tool_manager=mgr,
    )
    await plugin.callback.ensure()
    url = plugin.callback.url
    headers = {"Authorization": f"Bearer {plugin.callback.token}"}

    # Record a real admin event for session A
    ev_a = FakeEvent(umo="aiocqhttp:FriendMessage:AAA", sender_id="AAA", admin=True)
    plugin._record_event(ev_a)

    try:
        async with aiohttp.ClientSession() as session:
            # 1) Non-localhost Host header rejected with 403
            async with session.get(
                f"{url}/health",
                headers={**headers, "Host": "evil.example.com:16185"},
            ) as resp:
                assert resp.status == 403

            # 2) Missing / wrong Bearer token rejected with 401
            async with session.get(f"{url}/health") as resp:
                assert resp.status == 401
            async with session.get(f"{url}/health", headers={"Authorization": "Bearer wrong"}) as resp:
                assert resp.status == 401

            # 3) /health returns current version diagnostics
            async with session.get(f"{url}/health", headers=headers) as resp:
                assert resp.status == 200
                data = await resp.json()
                assert data["version"] == VERSION
                assert "active_tasks" in data
                assert "uptime_seconds" in data
                assert data["allow_management_ops"] is True

            # 4) POST /v1/im/send rejects missing file path with 400
            async with session.post(
                f"{url}/v1/im/send",
                headers=headers,
                json={"umo": "aiocqhttp:FriendMessage:AAA", "text": "hi", "files": [str(tmp_path / "nope.txt")]},
            ) as resp:
                assert resp.status == 400

            # 5) POST /v1/im/send succeeds for valid text + local file
            real_file = tmp_path / "ok.txt"
            real_file.write_text("payload", encoding="utf-8")
            async with session.post(
                f"{url}/v1/im/send",
                headers=headers,
                json={"umo": "aiocqhttp:FriendMessage:AAA", "text": "附件来了", "files": [str(real_file)]},
            ) as resp:
                assert resp.status == 200
                body = await resp.json()
                assert body["status"] == "ok"
                assert body["sent_chunks"] == 1
                assert body["sent_media"] == 1
                assert len(ctx.sent) == 2

            # 6) Cross-session isolation: explicit known UMO gets real admin event;
            # unknown UMO gets least-privilege _SyntheticEvent (is_admin == False)
            async with session.post(
                f"{url}/v1/tools/inspect_event/call",
                headers=headers,
                json={"umo": "aiocqhttp:FriendMessage:AAA", "arguments": {"note": "a"}},
            ) as resp:
                assert resp.status == 200
                d1 = await resp.json()
                assert "umo=aiocqhttp:FriendMessage:AAA|admin=True|note=a" in d1["result"]

            async with session.post(
                f"{url}/v1/tools/inspect_event/call",
                headers=headers,
                json={"umo": "aiocqhttp:FriendMessage:BBB", "arguments": {"note": "b"}},
            ) as resp:
                assert resp.status == 200
                d2 = await resp.json()
                assert "umo=aiocqhttp:FriendMessage:BBB|admin=False|note=b" in d2["result"]
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_callback_management_gate_and_self_mcp_antiloop(
    isolate_bridge_dirs: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    skills_root = tmp_path / "skills"
    (skills_root / "demo" / "scripts").mkdir(parents=True)
    (skills_root / "demo" / "SKILL.md").write_text("---\nname: demo\n---\n# Demo\n", encoding="utf-8")
    (skills_root / "demo" / "scripts" / "ok.py").write_text("print('hi')\n", encoding="utf-8")

    fake_sm = FakeSkillManager(skills_root)
    mgr = FakeMCPManager()
    plugin, _ = make_plugin(
        {
            "callback": {
                "enable_tool_callback": True,
                "port": find_free_port(),
                "allow_management_ops": False,
            }
        },
        tool_manager=mgr,
    )
    monkeypatch.setattr(plugin, "_get_skill_manager", lambda: fake_sm)
    monkeypatch.setattr(callback_mod, "get_astrbot_skills_path", lambda: str(skills_root))

    await plugin.callback.ensure()
    url = plugin.callback.url
    headers = {"Authorization": f"Bearer {plugin.callback.token}"}

    try:
        async with aiohttp.ClientSession() as session:
            # Read-only endpoints stay open when allow_management_ops=False
            async with session.get(f"{url}/v1/tools", headers=headers) as r:
                assert r.status == 200
            async with session.get(f"{url}/v1/mcp/servers", headers=headers) as r:
                assert r.status == 200
            async with session.get(f"{url}/v1/skills", headers=headers) as r:
                assert r.status == 200

            # action=test 是管理操作：stdio / HTTP 两种配置都不得放行，且不能有任何副作用
            for test_cfg in (
                {"command": "python", "args": ["srv.py"]},
                {"url": "http://127.0.0.1:9/mcp"},
            ):
                async with session.post(
                    f"{url}/v1/mcp/servers/good_srv/action",
                    headers=headers,
                    json={"action": "test", "config": test_cfg},
                ) as r:
                    assert r.status == 403, f"test 必须被管理门禁拦截：{test_cfg}"
            assert mgr.test_calls == [], "被拒绝的 test 不得启动 stdio 进程或发起外连"
            assert mgr.saved == 0, "被拒绝的 test 不得保存 MCP 配置"
            assert mgr.enable_calls == []

            # Write/script actions blocked with 403 when allow_management_ops=False
            for method, path, payload in [
                ("POST", "/v1/mcp/servers/good_srv/action", {"action": "save", "config": {"url": "http://127.0.0.1:9"}}),
                ("POST", "/v1/mcp/servers/good_srv/action", {"action": "delete"}),
                ("POST", "/v1/mcp/servers/good_srv/action", {"action": "enable"}),
                ("POST", "/v1/mcp/servers/good_srv/action", {"action": "reload"}),
                ("POST", "/v1/skills", {"name": "new-sk", "description": "d", "instructions": "i"}),
                ("POST", "/v1/skills/demo/action", {"action": "write_file", "relative_path": "SKILL.md", "content": "x"}),
                ("POST", "/v1/skills/demo/run_script", {"script_path": "scripts/ok.py"}),
            ]:
                async with session.request(method, f"{url}{path}", headers=headers, json=payload) as r:
                    assert r.status == 403, f"Expected 403 for {path} {payload}, got {r.status}"
            assert mgr.test_calls == []
            assert mgr.saved == 0
            assert mgr.enable_calls == []

            # Now enable management ops and verify _is_self_mcp_config blocks test/save/enable/reload
            plugin.config["callback"]["allow_management_ops"] = True
            self_cfg = {"command": "python", "args": ["C:/Shared/astrbot_mcp_server.py"]}
            for act_payload in [
                {"action": "test", "config": self_cfg},
                {"action": "save", "config": self_cfg},
                {"action": "enable"},
                {"action": "reload"},
            ]:
                async with session.post(
                    f"{url}/v1/mcp/servers/self_srv/action",
                    headers=headers,
                    json=act_payload,
                ) as r:
                    assert r.status == 403, f"Anti-loop failed for {act_payload}"
            assert mgr.test_calls == [], "自注册防循环不得启动进程"
            assert mgr.saved == 0, "自注册防循环不得保存配置"
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_callback_skill_bak_confirm_delete_and_script_env_timeout(
    isolate_bridge_dirs: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    skills_root = tmp_path / "skills"
    skill_dir = skills_root / "my-skill"
    (skill_dir / "scripts").mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: my-skill\n---\nORIGINAL\n", encoding="utf-8")
    (skill_dir / "scripts" / "check_env.py").write_text(
        "import os, json\n"
        "print(json.dumps({'openai': os.environ.get('OPENAI_API_KEY'), 'astrbot': os.environ.get('ASTRBOT_API_KEY')}))\n",
        encoding="utf-8",
    )
    (skill_dir / "scripts" / "slow.py").write_text(
        "import time\ntime.sleep(30)\n",
        encoding="utf-8",
    )

    monkeypatch.setenv("OPENAI_API_KEY", "sk-leak-test")
    monkeypatch.setenv("ASTRBOT_API_KEY", "ak-leak-test")

    fake_sm = FakeSkillManager(skills_root)
    plugin, _ = make_plugin(
        {
            "callback": {
                "enable_tool_callback": True,
                "port": find_free_port(),
                "allow_management_ops": True,
                "require_delete_confirm": True,
            }
        },
        tool_manager=FakeMCPManager(),
    )
    monkeypatch.setattr(plugin, "_get_skill_manager", lambda: fake_sm)
    monkeypatch.setattr(callback_mod, "get_astrbot_skills_path", lambda: str(skills_root))

    await plugin.callback.ensure()
    url = plugin.callback.url
    headers = {"Authorization": f"Bearer {plugin.callback.token}"}

    try:
        async with aiohttp.ClientSession() as session:
            # 1) write_file creates .bak before overwriting
            async with session.post(
                f"{url}/v1/skills/my-skill/action",
                headers=headers,
                json={"action": "write_file", "relative_path": "SKILL.md", "content": "UPDATED\n"},
            ) as r:
                assert r.status == 200
            assert (skill_dir / "SKILL.md").read_text(encoding="utf-8") == "UPDATED\n"
            assert "ORIGINAL" in (skill_dir / "SKILL.md.bak").read_text(encoding="utf-8")

            # 2) run_skill_script rejects non-numeric timeout_seconds with 400
            async with session.post(
                f"{url}/v1/skills/my-skill/run_script",
                headers=headers,
                json={"script_path": "scripts/check_env.py", "timeout_seconds": "not-a-number"},
            ) as r:
                assert r.status == 400

            # 3) run_skill_script strips sensitive env vars
            async with session.post(
                f"{url}/v1/skills/my-skill/run_script",
                headers=headers,
                json={"script_path": "scripts/check_env.py", "timeout_seconds": 10},
            ) as r:
                assert r.status == 200
                out = await r.json()
                assert '"openai": null' in out["stdout"]
                assert '"astrbot": null' in out["stdout"]

            # 4) run_skill_script timeout kills process tree and returns 504 (min clamp is 5s)
            async with session.post(
                f"{url}/v1/skills/my-skill/run_script",
                headers=headers,
                json={"script_path": "scripts/slow.py", "timeout_seconds": 5},
            ) as r:
                assert r.status == 504

            # 5) delete without confirm=true rejected (400); with confirm=true backs up then deletes
            async with session.post(
                f"{url}/v1/skills/my-skill/action",
                headers=headers,
                json={"action": "delete"},
            ) as r:
                assert r.status == 400
            assert skill_dir.exists()

            async with session.post(
                f"{url}/v1/skills/my-skill/action",
                headers=headers,
                json={"action": "delete", "confirm": True},
            ) as r:
                assert r.status == 200
                del_body = await r.json()
                backup_path = Path(del_body["backup"])
                assert backup_path.is_dir()
                assert (backup_path / "SKILL.md").is_file()
            assert not skill_dir.exists()
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_callback_cleanup_does_not_delete_newer_instance_files(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    cb_dir = isolate_bridge_dirs["callback"]

    p1, _ = make_plugin({"callback": {"enable_tool_callback": True, "port": find_free_port()}})
    p2, _ = make_plugin({"callback": {"enable_tool_callback": True, "port": find_free_port()}})
    await p1.callback.ensure()
    # Second instance starts and overwrites url/token
    await p2.callback.ensure()
    url2 = (cb_dir / "url").read_text(encoding="utf-8").strip()
    tok2 = (cb_dir / "token").read_text(encoding="utf-8").strip()
    assert url2 == p2.callback.url
    assert tok2 == p2.callback.token

    # Closing p1 must NOT delete p2's connection files
    await p1.terminate()
    assert (cb_dir / "url").is_file()
    assert (cb_dir / "url").read_text(encoding="utf-8").strip() == url2
    assert (cb_dir / "token").read_text(encoding="utf-8").strip() == tok2

    # Closing p2 deletes its own connection files
    await p2.terminate()
    assert not (cb_dir / "url").exists()
    assert not (cb_dir / "token").exists()
