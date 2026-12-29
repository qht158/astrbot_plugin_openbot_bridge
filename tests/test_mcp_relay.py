"""自动化回归测试：astrbot_mcp_server.py v1.6.0 的 relay/silent/direct 投递模式与红线安全规则。

使用 monkeypatch 隔离所有网络调用（不连真实 AstrBot、不发真实 QQ），完整覆盖：
1. astrbot_send_im 默认 delivery_mode="direct" 透传字段正常，回调挂掉时（提供 api_key_file）仍可走 OpenAPI 降级；
2. astrbot_send_im 传 delivery_mode="relay" / "silent" 以及 sender_name / relay_hint 时，准确透传至 /v1/im/send 并正确解析 deferred / synced 返回；
3. 红线安全测试：当本地回调抛 FileNotFoundError / RuntimeError / 网络异常，即使提供了有效 api_key_file，
   astrbot_send_im(delivery_mode="relay")、astrbot_send_im(delivery_mode="silent") 和 astrbot_whisper(...)
   绝不发起任何 OpenAPI 请求，且返回清晰拦截提示；
4. astrbot_whisper 默认 mode="relay"、mode="silent" 正常工作，传 mode="direct" 或非法值被拒绝；
   astrbot_send_im 传非法 delivery_mode 被拒绝。
"""

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# 确保能导入被测模块
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "mcp"))

import astrbot_mcp_server as mcp_module


@pytest.fixture
def mock_aiohttp_session():
    """Mock aiohttp.ClientSession 以拦截所有 HTTP 请求。"""
    with patch("astrbot_mcp_server.aiohttp.ClientSession") as mock_session_class:
        mock_session = MagicMock()
        # session.post() 应该返回一个 async context manager 对象
        mock_post_cm = MagicMock()
        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.text = AsyncMock(return_value='{"status": "ok"}')
        mock_post_cm.__aenter__ = AsyncMock(return_value=mock_response)
        mock_post_cm.__aexit__ = AsyncMock(return_value=None)
        mock_session.post.return_value = mock_post_cm
        mock_session_class.return_value.__aenter__.return_value = mock_session
        yield mock_session


@pytest.fixture
def mock_callback_conn(monkeypatch):
    """Mock _read_callback_conn 返回固定的 base_url 和 token。"""
    monkeypatch.setattr(mcp_module, "_read_callback_conn", lambda: ("http://127.0.0.1:16185", "test-token"))


@pytest.fixture
def mock_read_openapi_key(monkeypatch):
    """Mock _read_openapi_key 返回固定的 API Key。"""
    monkeypatch.setattr(mcp_module, "_read_openapi_key", lambda api_key_file="": "test-openapi-key" if api_key_file else "env-openapi-key")


@pytest.fixture
def mock_callback_request(monkeypatch):
    """Mock _callback_request 以控制回调行为。"""
    mock = AsyncMock()
    monkeypatch.setattr(mcp_module, "_callback_request", mock)
    return mock


@pytest.fixture
def mock_openapi_post(mock_aiohttp_session):
    """Mock OpenAPI POST 请求并记录调用次数。"""
    # mock_aiohttp_session 已经在 mock_aiohttp_session fixture 中设置了 post 返回值
    return mock_aiohttp_session


class TestDirectModeWithFallback:
    """测试 delivery_mode="direct" 默认行为与 OpenAPI 降级。"""

    @pytest.mark.asyncio
    async def test_direct_mode_callback_success(self, mock_callback_request, mock_callback_conn):
        """direct 模式：回调成功时返回本地回调结果，不走 OpenAPI。"""
        mock_callback_request.return_value = (200, {"status": "ok", "sent_chunks": 2, "sent_media": 1})

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试消息",
            delivery_mode="direct",
        )

        assert "本地回调直发" in result
        assert "段数：2" in result
        assert "媒体：1" in result
        mock_callback_request.assert_called_once()
        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("delivery_mode") == "direct"

    @pytest.mark.asyncio
    async def test_direct_mode_callback_failure_fallback_openapi(
        self, mock_callback_request, mock_callback_conn, mock_aiohttp_session, mock_openapi_post, mock_read_openapi_key
    ):
        """direct 模式：回调失败（FileNotFoundError）时自动降级 OpenAPI 并成功。"""
        mock_callback_request.side_effect = FileNotFoundError("回调连接文件不存在")

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试消息",
            delivery_mode="direct",
            api_key_file="/fake/key.txt",
        )

        assert "OpenAPI 降级直发" in result
        assert mock_openapi_post.post.called
        assert mock_openapi_post.post.call_count == 1

    @pytest.mark.asyncio
    async def test_direct_mode_sender_name_relay_hint_passed(self, mock_callback_request, mock_callback_conn):
        """direct 模式：sender_name 和 relay_hint 也应透传（虽主要用于 relay）。"""
        mock_callback_request.return_value = (200, {"status": "ok", "sent_chunks": 1, "sent_media": 0})

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试",
            delivery_mode="direct",
            sender_name="AgentA",
            relay_hint="测试提示",
        )

        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("sender_name") == "AgentA"
        assert payload.get("relay_hint") == "测试提示"
        assert payload.get("delivery_mode") == "direct"


class TestRelayAndSilentModes:
    """测试 delivery_mode="relay" 和 "silent" 的字段透传与返回解析。"""

    @pytest.mark.asyncio
    async def test_relay_mode_deferred(self, mock_callback_request, mock_callback_conn):
        """relay 模式：回调返回 deferred=True 时给出排队中提示。"""
        mock_callback_request.return_value = (200, {
            "status": "ok",
            "deferred": True,
            "relayed": True,
        })

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="后台任务完成汇报",
            delivery_mode="relay",
            sender_name="AgentC",
            relay_hint="请用轻松口吻转告用户",
        )

        assert "私下转述" in result
        assert "排队" in result
        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("delivery_mode") == "relay"
        assert payload.get("sender_name") == "AgentC"
        assert payload.get("relay_hint") == "请用轻松口吻转告用户"

    @pytest.mark.asyncio
    async def test_relay_mode_fallback_used(self, mock_callback_request, mock_callback_conn):
        """relay 模式：回调返回 fallback_used=True 时提示已降级直发。"""
        mock_callback_request.return_value = (200, {
            "status": "ok",
            "fallback_used": True,
            "sent_chunks": 1,
            "sent_media": 0,
        })

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="汇报",
            delivery_mode="relay",
        )

        assert "私下转述已降级直发" in result
        assert "段数：1" in result

    @pytest.mark.asyncio
    async def test_relay_mode_completed(self, mock_callback_request, mock_callback_conn):
        """relay 模式：回调返回正常完成。"""
        mock_callback_request.return_value = (200, {
            "status": "ok",
            "relayed": True,
            "silent": False,
        })

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="汇报",
            delivery_mode="relay",
        )

        assert "私下转述已完成" in result
        assert "写入对话历史" in result

    @pytest.mark.asyncio
    async def test_relay_mode_no_reply_silent(self, mock_callback_request, mock_callback_conn):
        """relay 模式：宿主主代理选择 [NO_REPLY] 暂不打扰用户（silent=True）。"""
        mock_callback_request.return_value = (200, {
            "status": "ok",
            "relayed": True,
            "silent": True,
        })

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="纯内部状态更新",
            delivery_mode="relay",
        )

        assert "无需打扰用户" in result

    @pytest.mark.asyncio
    async def test_silent_mode_synced(self, mock_callback_request, mock_callback_conn):
        """silent 模式：回调返回 synced=True 时提示成功。"""
        mock_callback_request.return_value = (200, {
            "status": "ok",
            "synced": True,
        })

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="静默记录",
            delivery_mode="silent",
            sender_name="Kimi",
        )

        assert "已静默写入宿主主代理对话上下文" in result
        assert "同步状态：成功" in result
        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("delivery_mode") == "silent"
        assert payload.get("sender_name") == "Kimi"

    @pytest.mark.asyncio
    async def test_silent_mode_failed(self, mock_callback_request, mock_callback_conn):
        """silent 模式：回调返回 synced=False 时提示失败。"""
        mock_callback_request.return_value = (200, {
            "status": "ok",
            "synced": False,
        })

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="静默记录",
            delivery_mode="silent",
        )

        assert "已静默写入宿主主代理对话上下文" in result
        assert "同步状态：失败" in result


class TestRedLineSafetyRule:
    """红线安全规则测试：relay/silent 模式下回调失败时绝不降级 OpenAPI。"""

    @pytest.mark.asyncio
    async def test_relay_mode_callback_filenotfound_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """relay 模式：回调抛 FileNotFoundError，即使有 api_key_file 也绝不走 OpenAPI。"""
        mock_callback_request.side_effect = FileNotFoundError("回调连接文件不存在")

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="私下汇报",
            delivery_mode="relay",
            api_key_file="/fake/key.txt",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert "私下转述/静默留档必须通过本机 AstrBot 回调通道完成" in result
        assert "已拒绝降级" in result
        assert not mock_openapi_post.post.called, "relay 模式下回调失败时绝不允许降级 OpenAPI！"
        mock_callback_request.assert_called_once()

    @pytest.mark.asyncio
    async def test_relay_mode_callback_runtimeerror_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """relay 模式：回调抛 RuntimeError（连接失败），绝不降级。"""
        mock_callback_request.side_effect = RuntimeError("连不上回调服务")

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="私下汇报",
            delivery_mode="relay",
            api_key_file="/fake/key.txt",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert not mock_openapi_post.post.called

    @pytest.mark.asyncio
    async def test_relay_mode_callback_network_error_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """relay 模式：回调抛 aiohttp.ClientError，绝不降级。"""
        mock_callback_request.side_effect = mcp_module.aiohttp.ClientError("网络异常")

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="私下汇报",
            delivery_mode="relay",
            api_key_file="/fake/key.txt",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert not mock_openapi_post.post.called

    @pytest.mark.asyncio
    async def test_silent_mode_callback_filenotfound_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """silent 模式：回调抛 FileNotFoundError，绝不降级。"""
        mock_callback_request.side_effect = FileNotFoundError("回调连接文件不存在")

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="静默记录",
            delivery_mode="silent",
            api_key_file="/fake/key.txt",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert not mock_openapi_post.post.called

    @pytest.mark.asyncio
    async def test_silent_mode_callback_runtimeerror_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """silent 模式：回调抛 RuntimeError，绝不降级。"""
        mock_callback_request.side_effect = RuntimeError("连不上回调服务")

        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="静默记录",
            delivery_mode="silent",
            api_key_file="/fake/key.txt",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert not mock_openapi_post.post.called

    @pytest.mark.asyncio
    async def test_whisper_relay_mode_callback_failure_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """astrbot_whisper(mode="relay")：回调失败时绝不降级 OpenAPI。"""
        mock_callback_request.side_effect = FileNotFoundError("回调连接文件不存在")

        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="私下悄悄话",
            mode="relay",
            sender_name="AgentE",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert not mock_openapi_post.post.called

    @pytest.mark.asyncio
    async def test_whisper_silent_mode_callback_failure_no_openapi_fallback(
        self, mock_callback_request, mock_callback_conn, mock_openapi_post, mock_read_openapi_key
    ):
        """astrbot_whisper(mode="silent")：回调失败时绝不降级 OpenAPI。"""
        mock_callback_request.side_effect = RuntimeError("连不上回调服务")

        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="静默留档",
            mode="silent",
            sender_name="AgentM",
        )

        assert "禁止降级 OpenAPI 直发" in result
        assert not mock_openapi_post.post.called


class TestAstrbotWhisper:
    """测试 astrbot_whisper 专用工具。"""

    @pytest.mark.asyncio
    async def test_whisper_default_relay_mode(self, mock_callback_request, mock_callback_conn):
        """whisper 默认 mode="relay" 正常工作。"""
        mock_callback_request.return_value = (200, {"status": "ok", "synced": True})

        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="悄悄话",
            sender_name="AgentF",
        )

        assert "私下转述已完成" in result or "私下转述" in result
        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("delivery_mode") == "relay"
        assert payload.get("sender_name") == "AgentF"

    @pytest.mark.asyncio
    async def test_whisper_silent_mode(self, mock_callback_request, mock_callback_conn):
        """whisper mode="silent" 正常工作。"""
        mock_callback_request.return_value = (200, {"status": "ok", "synced": True})

        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="静默记录",
            mode="silent",
            sender_name="AgentG",
        )

        assert "已静默写入宿主主代理对话上下文" in result
        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("delivery_mode") == "silent"
        assert payload.get("sender_name") == "AgentG"

    @pytest.mark.asyncio
    async def test_whisper_invalid_mode_direct_rejected(self):
        """whisper 传 mode="direct" 被拒绝。"""
        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试",
            mode="direct",
        )

        assert "仅支持 mode=relay 或 mode=silent" in result
        assert "收到非法值：direct" in result

    @pytest.mark.asyncio
    async def test_whisper_invalid_mode_other_rejected(self):
        """whisper 传非法 mode 被拒绝。"""
        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试",
            mode="invalid",
        )

        assert "仅支持 mode=relay 或 mode=silent" in result
        assert "invalid" in result

    @pytest.mark.asyncio
    async def test_whisper_empty_umo_rejected(self):
        """whisper 空 umo 被拒绝。"""
        result = await mcp_module.astrbot_whisper(
            umo="",
            text="测试",
        )
        assert "umo 不能为空" in result

    @pytest.mark.asyncio
    async def test_whisper_empty_text_rejected(self):
        """whisper 空 text 被拒绝。"""
        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="",
        )
        assert "text 不能为空" in result

    @pytest.mark.asyncio
    async def test_whisper_with_media_paths(self, mock_callback_request, mock_callback_conn, monkeypatch):
        """whisper 支持 image_path 和 file_path（分号分隔）。"""
        monkeypatch.setattr("pathlib.Path.is_file", lambda self: True)

        mock_callback_request.return_value = (200, {"status": "ok", "synced": True})

        result = await mcp_module.astrbot_whisper(
            umo="aiocqhttp:FriendMessage:123456",
            text="带图片",
            mode="relay",
            image_path="C:/a.png;C:/b.png",
            file_path="C:/doc.pdf",
        )

        call_args = mock_callback_request.call_args
        payload = call_args.kwargs.get("json_body", {})
        assert payload.get("images") == ["C:/a.png", "C:/b.png"]
        assert payload.get("files") == ["C:/doc.pdf"]


class TestInvalidDeliveryMode:
    """测试 astrbot_send_im 非法 delivery_mode 被拒绝。"""

    @pytest.mark.asyncio
    async def test_send_im_invalid_delivery_mode_rejected(self):
        """send_im 传非法 delivery_mode 直接返回错误，不发任何请求。"""
        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试",
            delivery_mode="invalid",
        )

        assert "非法 delivery_mode" in result
        assert "invalid" in result
        assert "仅支持 direct / relay / silent" in result

    @pytest.mark.asyncio
    async def test_send_im_empty_umo_rejected(self):
        """send_im 空 umo 被拒绝。"""
        result = await mcp_module.astrbot_send_im(
            umo="",
            text="测试",
        )
        assert "umo 不能为空" in result

    @pytest.mark.asyncio
    async def test_send_im_no_content_rejected(self):
        """send_im 无文本无媒体被拒绝。"""
        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="",
        )
        assert "至少要提供一个非空项" in result


class TestMediaPathValidation:
    """测试媒体文件路径校验。"""

    @pytest.mark.asyncio
    async def test_send_im_invalid_image_path_rejected(self, monkeypatch):
        """send_im 传不存在的图片路径被拒绝。"""
        monkeypatch.setattr("pathlib.Path.is_file", lambda self: False)
        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试",
            image_path="C:/not_exist.png",
        )
        assert "图片文件不存在" in result

    @pytest.mark.asyncio
    async def test_send_im_invalid_file_path_rejected(self, monkeypatch):
        """send_im 传不存在的附件路径被拒绝。"""
        monkeypatch.setattr("pathlib.Path.is_file", lambda self: False)
        result = await mcp_module.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:123456",
            text="测试",
            file_path="C:/not_exist.pdf",
        )
        assert "附件文件不存在" in result


if __name__ == "__main__":
    pytest.main([__file__, "-v"])