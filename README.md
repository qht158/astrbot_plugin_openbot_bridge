# AstrBot ↔ OpenBot 桥接插件

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

在 AstrBot 已接入的 IM 平台（QQ / 微信 / Telegram / WebChat 等）里直接调用本机 **OpenBot** 智能体协作干活，结果自动原路回传；支持可视化独立面板自动检测本机 OpenBot 助手与已接入群聊/频道/私聊，告别手抄 ID 与配置文件。

---

## 快速安装与 OpenBot 接入教程（新手 3 步连上）

> **前提条件**：AstrBot（建议 `>= 4.30.4`）与 OpenBot 需运行在**同一台电脑**上（OpenBot 本地脚本接口默认仅监听本机 `127.0.0.1`；若 AstrBot 跑在 Docker 容器内，需将宿主机的 OpenBot 自动化目录挂载进容器并放通宿主机访问）。

### 一眼看懂：OpenBot 侧需要做什么？

| 使用程度 | 能做什么 | OpenBot 侧操作 |
| :--- | :--- | :--- |
| **基础双向对话（必做，约 1 分钟）** | 在 QQ / 微信里 `@助手` 或由宿主主模型自动派活给 OpenBot，结果自动回传；在可视化面板勾选助手与群聊 | **只需打开 1 个开关**：给目标助手开启 **Local scripts**（不用手填网址和密钥） |
| **进阶反向控制（可选）** | 让 OpenBot 助手反向调用 AstrBot 的插件工具、技能、MCP、主动发图/发消息或热重载插件 | 在 OpenBot 的 MCP 设置里挂载配套的 `astrbot_mcp_server.py` 本地服务 |

### 第 1 步：安装插件到 AstrBot

- **方式 A（推荐）**：下载本仓库 Release 的 `astrbot_plugin_openbot_bridge-v*.zip`，在 AstrBot WebUI **「插件 → 上传安装」** 直接上传并启用。
- **方式 B（手动）**：将整个 `astrbot_plugin_openbot_bridge` 目录放到 AstrBot 的 `data/plugins/` 目录下，重启或在后台启用插件。

### 第 2 步：在 OpenBot 开启 `Local scripts`（唯一必做项）

这一步需在 OpenBot 客户端里手动开启：

1. 打开 OpenBot，进入想接入的智能体聊天窗口。
2. 点开右侧 **Agent 设置（Settings）→ Permissions（权限）→ 打开 `Local scripts`（本地脚本）**。
   - 想在面板里检测到几个助手，就给哪几个打开开关。
   - 建议顺手把每小时调用上限调高（默认 30 次/小时，消息和定时例程共用该额度）。
3. 打开后，OpenBot 会自动在本机配置目录生成 `url` 和 `token` 文件（Windows 默认位于 `%APPDATA%\OpenBot\automation`），**桥接插件会自动探测读取，无需手动抄写地址或令牌**。

### 第 3 步：打开独立可视化面板点选生效

1. 刷新 AstrBot 后台，进入 **「扩展功能 → OpenBot 桥接面板」**。
2. 点击右上角 **重新检测**，即可自动列出本机所有已开启 `Local scripts` 的 OpenBot 助手，以及 AstrBot 已接入的群聊、频道与私聊会话。
3. 直接点选 **默认目标助手**（可选）以及需要放行或全量转发的群聊/私聊，点击 **保存助手与会话选择** 即刻生效。
   - 安全默认：仅 AstrBot 管理员可用，防止陌生人在群里指挥你本机的 OpenBot；需要给指定群或好友放行时，在面板「群频道与会话权限」里直接勾选即可。

### 进阶（可选）：让 OpenBot 反向调用 AstrBot 插件与主动推消息

如果你还想让 OpenBot 智能体反过来调用 AstrBot 的插件工具、技能、MCP、主动向 QQ/微信推消息或同步直连宿主主代理：

1. 获取配套的 `astrbot_mcp_server.py`（随 Release 附件提供）。
2. 在 OpenBot 的 **MCP 服务器设置** 中新增一条本地 stdio MCP（例如命名为 `astrbot_tools`），启动命令填 AstrBot 所在 Python 路径，参数填 `astrbot_mcp_server.py` 的本地路径。
3. **大部分能力免填 API Key**：查询/调用 AstrBot 插件工具与 MCP、技能管理、本地发图/发文件/推消息、宿主同步直连均默认走插件自带的本机回调（`127.0.0.1:16185`），开箱即用。
4. **仅两项需要 AstrBot OpenAPI Key**：如需让 OpenBot 执行 AstrBot `/` 指令或定向热重载单个插件，在 AstrBot 后台生成对应权限的 API Key 并保存到 OpenBot 密钥库（名称 `ASTRBOT_API_KEY`）即可。

### 新手常见问题排查

- **面板提示「未检测到可用助手」**：检查 OpenBot 是否正在运行，以及是否至少为一个助手打开了 **Settings → Permissions → Local scripts**；若自定义了 OpenBot 数据目录，可在插件配置 `openbot.automation_dir` 中指定路径。
- **普通群成员发 `/ask` 没反应**：默认 `only_admin = true` 仅管理员可用，在「OpenBot 桥接面板 → 群频道与会话权限」里给对应群勾选「放行白名单」并保存即可。

---

## 核心能力与文件结构

- **独立可视化管理面板（v1.8.0）**：位于 AstrBot 后台 **「扩展功能 → OpenBot 桥接面板」**，自适应深浅主题，支持：
  - **OpenBot 助手选择**：多列卡片网格展示全部已开启 `Local scripts` 的助手、在途任务与例程数，支持一键设默认、探测连通延迟、配置分工提示。
  - **群频道与会话权限**：自动扫描本机 AstrBot 已接入会话，按适配器分组折叠、按群聊/频道/私聊筛选，一键切换「放行白名单」与「全量转发」，并支持手动补录新群 UMO。
  - **回传策略与任务监测**：可视化调整异步回传方式（`relay / direct / silent`）、夜间免打扰、进度心跳、入站上下文与限流护栏，实时查看并取消在途任务。
- **目录结构**：
  - `main.py` — 插件入口、指令、LLM 子代理工具与 WebUI 接口注册
  - `views/dashboard/index.html` — 独立可视化管理面板前端
  - `bridge/dashboard.py` — 面板后端服务（助手探测、会话扫描、配置保存、任务管理）
  - `bridge/utils.py` — 代码块感知分段、配置钳制、指纹与结构化日志
  - `bridge/client.py` — OpenBot 本地 API 客户端（连接缓存、退避重试、助手列表缓存）
  - `bridge/tasks.py` — 在途任务持久化、重载续跑、串行排队、去重限流与发送锁
  - `bridge/relay.py` — 私信唤醒宿主主代理转述（`relay`）与同步群聊直连（`POST /v1/host/chat`）
  - `bridge/inbound.py` — 入站引用消息、本地媒体路径与近期只读对话摘要自动附带
  - `bridge/batcher.py` — 多伙伴并发批次汇聚与夜间免打扰降级
  - `bridge/callback.py` — 本机反向工具回调服务（`127.0.0.1:16185`）
  - `astrbot_push.ps1` — OpenBot 侧主动推送消息/图片/文件到 IM 的辅助脚本

---

## 日常用法

### 1. 子代理模式（推荐：正常聊天直接派活）

插件默认向 AstrBot 宿主主模型注册 4 个 LLM 工具，平时不用敲指令，直接聊天提需求即可由主模型自动派单：

- `openbot_list_agents`：查看本机哪些 OpenBot 助手在线、在途任务数、本小时投递数与分工提示
- `openbot_delegate`：同步派活给指定（或默认）OpenBot 助手，拿回结果由主模型整理回复；超过 `subagent.sync_timeout_seconds`（默认 **90 秒**）自动无缝转后台继续等待并回传
- `openbot_delegate_async`：直接派发长任务到后台（支持 `agent="all"` 并发），完成后自动发回会话
- `openbot_task_status`：查询当前会话在途与近期任务的阶段进度与耗时

### 2. 手动命令（快捷直达）

```text
/ask <问题>            交给默认助手（配置里的 target_agent）
/ask @助手名 <问题>    指定某个 OpenBot 助手
/ask all <问题>        同时问所有已开启 Local scripts 的助手（仅管理员，默认并发上限 3）
/ask status            查看 OpenBot 连接状态和可用助手列表
/ask umo               查看当前会话 UMO（用于白名单或主动推送）
/ask tasks             列出当前会话进行中的任务（编号、助手、进度、耗时）
/ask last              取回当前会话最近一次任务的结果或状态
/ask cancel [编号|all] 停止当前会话在途任务
/ask diag              诊断连接、任务、回调与近期审计记录
```

`/ask @名字` 或默认助手未找到 / 未开启 `Local scripts` 时会明确报错提示，绝不静默改派；模糊匹配命中多个助手时会列出候选供二次确认。

---

## 权限与主要配置项

可在 **「OpenBot 桥接面板」** 可视化修改，也可在 AstrBot 插件配置页调整：

| 分组 | 配置项 | 说明 |
| :--- | :--- | :--- |
| `bridge_general` | `only_admin` | 默认 `true`，仅 AstrBot 管理员可用 |
| `bridge_general` | `allowed_sender_ids` / `allowed_umos` | 发送者 ID / 会话 UMO 白名单，命中即放行 |
| `bridge_general` | `target_agent` | 默认目标助手名或 ID，留空时仅单助手自动选中 |
| `bridge_general` | `forward_all` / `forward_umos` / `forward_group_require_at` | 将指定会话的普通消息直接转发给 OpenBot（群聊默认仅 `@` 时转发） |
| `bridge_general` | `sync_push_to_context` / `max_concurrent_per_umo` / `dedup_window_seconds` | 后台回传同步写上下文、单会话并发上限（默认 3）、防重投窗口（默认 45s） |
| `openbot` | `automation_dir` / `timeout_seconds` / `timeout_grace_seconds` | 自动化目录（留空自动探测）、主超时（600s）与低频续等宽限期（1800s） |
| `subagent` | `enable_subagent_tools` / `async_delivery_mode` / `routing_hint` | 子代理工具开关、异步回传方式（`relay / direct / silent`）、分工提示 |
| `batcher` | `batch_window_seconds` / `quiet_hours_enabled` / `quiet_hours_range` | 多伙伴批次汇聚窗口、夜间免打扰时段（默认 `23:30-08:00`） |
| `progress` | `enable_progress` / `progress_notify_enabled` / `progress_notify_min_interval` | 长任务阶段进度心跳与提醒节流间隔 |
| `inbound` | `enable_reference` / `enable_media` / `enable_history` | 派单时是否自动附带引用消息、本地媒体路径与近期只读对话摘要 |
| `callback` | `enable_tool_callback` / `port` / `allow_management_ops` | 本机反向工具回调开关、端口（默认 `16185`）与写操作权限控制 |

---

## 三种异步回传方式：`relay` / `direct` / `silent`

| 方式 | 用户看到什么 | 适用场景 |
| :--- | :--- | :--- |
| **`relay`（默认）** | 私信唤醒宿主主代理，由其用自己的口吻整理后回复（若认为无需打扰可静默） | 日常后台任务、汇报类推送 |
| **`direct`** | 插件直接发送「【助手名 #任务号】+ 原文」 | 需要一字不改直出原文 |
| **`silent`** | 不向 IM 发消息，仅静默写入对话上下文供后续追问参考 | 夜间免打扰、纯后台记录 |

---

## 已知边界

- OpenBot 的 `Local scripts` 接口面向单个智能体，且仅监听本机 `127.0.0.1`；跨机器部署需自行建立受控内网隧道并配置 `openbot.automation_dir`。
- 智能体等待人工审批、提问或浏览器接管时，插件会把待办状态实时转达给用户，需在 OpenBot 客户端内完成确认。
- OpenBot 侧每小时调用上限由消息和例程共用，开启全量转发前请留意额度设置。
- `relay` 模式要求目标会话已有对话历史且宿主支持 `build_main_agent`；不满足时按 `subagent.relay_fallback_to_direct` 自动回退 `direct`。

---

## 开源协议

本项目基于 [MIT License](LICENSE) 开源。
