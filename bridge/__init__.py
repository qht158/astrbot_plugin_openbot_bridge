"""OpenBot Bridge 内部模块。

模块划分：
    utils    文本切分、配置钳制、指纹、路径探测、结构化日志与审计
    client   OpenBot 本地脚本 API 客户端（连接缓存、退避重试、轮询）
    tasks    在途任务管理（持久化、队列、去重、限流、回发）
    relay    私信唤醒宿主主代理，让她用自己的口吻转述结果
    callback 反向工具回调 HTTP 服务（供 OpenBot 子代理调用）
"""

from __future__ import annotations

from .utils import (
    CLIENT_MESSAGE_PREFIX,
    MAX_CHUNK_SIZE,
    PLUGIN_NAME,
    VALID_DELIVERY_MODES,
    VERSION,
    _default_automation_dir,
    _default_callback_dir,
    normalize_delivery_mode,
    split_text,
)

__all__ = [
    "CLIENT_MESSAGE_PREFIX",
    "MAX_CHUNK_SIZE",
    "PLUGIN_NAME",
    "VALID_DELIVERY_MODES",
    "VERSION",
    "_default_automation_dir",
    "_default_callback_dir",
    "normalize_delivery_mode",
    "split_text",
]
