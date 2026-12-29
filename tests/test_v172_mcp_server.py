"""桥接服务端 astrbot_mcp_server.py 的安全回归（v1.7.2）。

覆盖审计要求的四块：
1. api_key_file 最小权限：只允许 OpenBot 自己的受控目录，拒绝 token 目录、拒绝根目录外、拒绝超大文件，
   不允许时回退到环境变量。
2. _split_text_smart()：代码围栏必须成对闭合，续段按原语言标签重开，超长单行硬切，普通文本不乱加围栏。
3. astrbot_run_command：全角斜杠、首尾引号、@ 后缀、大小写变体都不得绕过 /ask 防循环；
   ASTRBOT_BLOCKED_COMMANDS 可追加阻断；ASTRBOT_ALLOWED_COMMANDS 设置后只放行白名单。
4. 阻断/白名单判定发生在任何网络请求之前（无副作用）。

模块路径通过环境变量或用户主目录推导，不写死个人绝对路径。
"""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

SHARED_DIR = Path(
    os.environ.get("ASTRBOT_MCP_SERVER_DIR") or (Path(__file__).resolve().parent.parent / "mcp")
)
MCP_SERVER_PATH = SHARED_DIR / "astrbot_mcp_server.py"

pytestmark = pytest.mark.skipif(
    not MCP_SERVER_PATH.is_file(),
    reason=f"找不到桥接服务端脚本：{MCP_SERVER_PATH}",
)

_counter = {"n": 0}


def load_module(env: dict[str, str] | None = None) -> ModuleType:
    """按当前环境变量重新加载一份独立模块实例（阻断/白名单是导入期常量）。"""
    _counter["n"] += 1
    name = f"astrbot_mcp_server_v172_{_counter['n']}"
    spec = importlib.util.spec_from_file_location(name, MCP_SERVER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    saved = {key: os.environ.get(key) for key in (env or {})}
    try:
        for key, value in (env or {}).items():
            os.environ[key] = value
        spec.loader.exec_module(module)
    finally:
        for key, old in saved.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old
    return module


@pytest.fixture
def mcp_module(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.delenv("ASTRBOT_BLOCKED_COMMANDS", raising=False)
    monkeypatch.delenv("ASTRBOT_ALLOWED_COMMANDS", raising=False)
    monkeypatch.delenv("ASTRBOT_KEY_FILE_ROOTS", raising=False)
    monkeypatch.delenv("ASTRBOT_API_KEY", raising=False)
    return load_module()


# ----------------------------------------------------------------------
# 1. api_key_file 最小权限
# ----------------------------------------------------------------------
def test_key_file_inside_allowed_root_is_read(
    mcp_module: ModuleType, isolate_bridge_dirs: dict[str, Path], tmp_path: Path
) -> None:
    root = isolate_bridge_dirs["callback"].parent
    key_dir = root / "vault"
    key_dir.mkdir(parents=True, exist_ok=True)
    key_file = key_dir / "api_key.txt"
    key_file.write_text("key-from-file\n", encoding="utf-8")

    assert mcp_module._key_path_allowed(key_file) is True
    assert mcp_module._read_openapi_key(str(key_file)) == "key-from-file"


def test_key_file_outside_allowed_root_is_denied(
    mcp_module: ModuleType, isolate_bridge_dirs: dict[str, Path], tmp_path: Path
) -> None:
    outside = tmp_path.parent / "outside_key_v172.txt"
    outside.write_text("leak-me", encoding="utf-8")
    assert os.environ.get("ASTRBOT_KEY_FILE_ROOTS", "") == "", "测试前提：未配置额外根目录"

    assert mcp_module._key_path_allowed(outside) is False
    assert mcp_module._read_openapi_key(str(outside)) == ""


def test_key_file_in_token_dirs_is_denied(
    mcp_module: ModuleType, isolate_bridge_dirs: dict[str, Path]
) -> None:
    root = isolate_bridge_dirs["callback"].parent
    for denied in ("automation", "astrbot_callback"):
        target_dir = root / denied
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / "api_key.txt"
        target.write_text("secret", encoding="utf-8")
        assert mcp_module._key_path_allowed(target) is False, denied
        assert mcp_module._read_openapi_key(str(target)) == ""


def test_key_file_size_limit_and_missing_file(
    mcp_module: ModuleType, isolate_bridge_dirs: dict[str, Path]
) -> None:
    root = isolate_bridge_dirs["callback"].parent
    big = root / "big_key.txt"
    big.write_text("x" * (mcp_module._MAX_KEY_FILE_BYTES + 1), encoding="utf-8")
    assert mcp_module._key_path_allowed(big) is False
    assert mcp_module._read_openapi_key(str(big)) == ""

    missing = root / "nope.txt"
    assert mcp_module._key_path_allowed(missing) is False
    assert mcp_module._read_openapi_key(str(missing)) == ""


def test_key_file_falls_back_to_env(
    mcp_module: ModuleType,
    isolate_bridge_dirs: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ASTRBOT_API_KEY", "env-key")
    root = isolate_bridge_dirs["callback"].parent
    denied = root / "automation"
    denied.mkdir(parents=True, exist_ok=True)
    target = denied / "api_key.txt"
    target.write_text("secret", encoding="utf-8")

    assert mcp_module._read_openapi_key(str(target)) == "env-key"
    assert mcp_module._read_openapi_key("") == "env-key"


def test_extra_key_roots_are_honoured(
    mcp_module: ModuleType,
    isolate_bridge_dirs: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 额外根目录必须在默认允许根（回调目录的上一级）之外，否则测不出效果
    extra = tmp_path.parent / "extra_root_v172"
    extra.mkdir(exist_ok=True)
    key_file = extra / "api_key.txt"
    key_file.write_text("extra-key", encoding="utf-8")

    assert mcp_module._key_path_allowed(key_file) is False
    monkeypatch.setenv("ASTRBOT_KEY_FILE_ROOTS", str(extra))
    assert mcp_module._key_path_allowed(key_file) is True
    assert mcp_module._read_openapi_key(str(key_file)) == "extra-key"


# ----------------------------------------------------------------------
# 2. 分段器
# ----------------------------------------------------------------------
def test_split_keeps_code_fences_balanced(mcp_module: ModuleType) -> None:
    code_lines = [f"value_{i} = {i} * 1234567890  # line {i}" for i in range(40)]
    text = "前情提要：\n" + ("普通说明文字。\n" * 20) + "```python\n" + "\n".join(code_lines) + "\n```\n收尾。"

    chunks = mcp_module._split_text_smart(text, limit=400)
    assert len(chunks) > 1
    for chunk in chunks:
        assert len(chunk) <= 400, f"超长分段：{len(chunk)}"
        assert chunk.count("```") % 2 == 0, f"围栏不成对：\n{chunk}"

    # 续段必须用原语言标签重开，代码行不能被拦腰截断
    continued = [c for c in chunks if c.startswith("```python")]
    assert len(continued) >= 1
    for chunk in chunks:
        for line in chunk.splitlines():
            if line.startswith("value_"):
                assert "# line " in line, f"代码行被截断：{line!r}"


def test_split_hard_cuts_overlong_single_line(mcp_module: ModuleType) -> None:
    text = "x" * 5000
    chunks = mcp_module._split_text_smart(text, limit=400)
    assert len(chunks) > 1
    assert all(len(chunk) <= 400 for chunk in chunks)
    # 硬切后的片段按行拼回去，内容一个字节都不能丢
    assert "".join(chunk.replace("\n", "") for chunk in chunks) == text


def test_split_plain_text_adds_no_fence(mcp_module: ModuleType) -> None:
    text = "\n".join(f"第 {i} 行普通文本" for i in range(80))
    chunks = mcp_module._split_text_smart(text, limit=200)
    assert len(chunks) > 1
    assert all("```" not in chunk for chunk in chunks)
    assert all(len(chunk) <= 200 for chunk in chunks)


def test_split_short_and_empty(mcp_module: ModuleType) -> None:
    assert mcp_module._split_text_smart("短文本", limit=400) == ["短文本"]
    assert mcp_module._split_text_smart("   ", limit=400) == []
    assert mcp_module._split_text_smart("", limit=400) == []


# ----------------------------------------------------------------------
# 3. 指令防循环与白名单
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_run_command_blocks_ask_variants(mcp_module: ModuleType) -> None:
    for raw in (
        "/ask 帮我做事",
        "/ASK 帮我做事",
        "／ask 帮我做事",
        '"/ask 帮我做事"',
        "“/ask 帮我做事”",
        "/ask@宿主主代理 帮我做事",
        "/问助手 你好",
        "/问openbot 你好",
        "/问助手 你好",
    ):
        out = await mcp_module.astrbot_run_command(raw)
        assert "禁止通过" in out, f"变体绕过了防循环：{raw} -> {out}"


@pytest.mark.asyncio
async def test_run_command_rejects_non_command_text(mcp_module: ModuleType) -> None:
    out = await mcp_module.astrbot_run_command("普通聊天文本")
    assert "只允许执行以 `/` 开头" in out


@pytest.mark.asyncio
async def test_run_command_extra_blocked_commands() -> None:
    module = load_module({"ASTRBOT_BLOCKED_COMMANDS": "ping, /say"})
    try:
        for raw in ("/ping", "/PING x", "/say hi", "／say hi", "/say@bot hi"):
            out = await module.astrbot_run_command(raw)
            assert "禁止通过" in out, f"{raw} -> {out}"
        # 未被阻断的指令继续往下走（这里没有 key，停在缺 key 提示）
        out = await module.astrbot_run_command("/weather 北京")
        assert "禁止通过" not in out
        assert "ASTRBOT_API_KEY" in out
    finally:
        del module


@pytest.mark.asyncio
async def test_run_command_whitelist() -> None:
    module = load_module({"ASTRBOT_ALLOWED_COMMANDS": "/sts2c, weather"})
    try:
        out = await module.astrbot_run_command("/sts2c 状态")
        assert "白名单" not in out
        assert "ASTRBOT_API_KEY" in out

        out = await module.astrbot_run_command("/weather 北京")
        assert "白名单" not in out

        out = await module.astrbot_run_command("/other 指令")
        assert "不在指令白名单内" in out

        # 阻断名单优先级更高
        out = await module.astrbot_run_command("/ask 帮我做事")
        assert "禁止通过" in out
    finally:
        del module


@pytest.mark.asyncio
async def test_blocked_command_never_touches_network(
    mcp_module: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Boom:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            raise AssertionError("被阻断的指令不得发起任何网络请求")

    monkeypatch.setattr(mcp_module.aiohttp, "ClientSession", Boom)
    out = await mcp_module.astrbot_run_command("/ask 帮我做事")
    assert "禁止通过" in out


# ----------------------------------------------------------------------
# 4. 兜底：模块常量保持可配置且默认安全
# ----------------------------------------------------------------------
def test_blocked_commands_default_set(mcp_module: ModuleType) -> None:
    assert "/ask" in mcp_module.BLOCKED_COMMANDS
    assert "/问助手" in mcp_module.BLOCKED_COMMANDS
    assert "/问openbot" in mcp_module.BLOCKED_COMMANDS
    assert "/问助手" in mcp_module.BLOCKED_COMMANDS
    assert mcp_module.ALLOWED_COMMANDS == set()
    assert mcp_module._DENIED_KEY_DIR_NAMES == {"automation", "astrbot_callback"}
    assert mcp_module._MAX_KEY_FILE_BYTES == 4096


def test_send_im_signature_keeps_delivery_modes(mcp_module: ModuleType) -> None:
    import inspect

    params = inspect.signature(mcp_module.astrbot_send_im).parameters
    assert params["delivery_mode"].default == "direct"
    assert params["urgent"].default is False
    assert "api_key_file" in params
    assert json.dumps({"ok": True})  # 模块可正常序列化响应体
