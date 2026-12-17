# AstrBot ↔ OpenBot 桥接插件

在这个插件的配合下，你可以在 AstrBot 已接入的 IM 平台（QQ / 微信 / Telegram / WebChat 等）里直接和本机 OpenBot 的智能体对话，智能体的回答会原路转回 IM。

## 文件结构

- `main.py` — 插件入口，命令与 LLM 工具注册
- `bridge/` — 模块化核心逻辑（v1.5.0 拆分）
  - `utils.py` — 分段、配置钳制、指纹、结构化日志
  - `client.py` — OpenBotClient：连接缓存、退避重试、智能体列表缓存
  - `tasks.py` — TaskManager：持久化续跑、串行排队、防重投、限流、回发锁、三种投递方式
  - `relay.py` — RelayDispatcher：私信唤醒宿主主代理，让她用自己的口吻转述（v1.6.0）
  - `callback.py` — CallbackServer：11 个回调端点 + 新增 `/v1/im/send`、安全加固
- `metadata.yaml` — 插件元数据
- `_conf_schema.json` — 配置项定义
- `astrbot_push.ps1` — OpenBot 侧主动把消息推回 IM 的脚本（v1.5.0 多模态、分段、双通道）
- `CHANGELOG.md` — 版本变更记录

## 安装

把整个 `astrbot_plugin_openbot_bridge` 目录放进 AstrBot 的插件目录：

    %USERPROFILE%\.astrbot\data\plugins\astrbot_plugin_openbot_bridge

然后在 AstrBot WebUI 的「插件」页点重载，或者重启 AstrBot。

## 前置条件：给智能体开 Local scripts

这一步只能你在 OpenBot 里点，脚本改不了：

1. 打开 OpenBot 里目标智能体的私聊
2. 右侧 Agent 设置 > Permissions > 打开 **Local scripts**
3. 打开后 OpenBot 会在 `%APPDATA%\OpenBot\automation` 下生成 `url` 和 `token` 两个文件，插件会自动读取，不需要手填

开完后可以顺手把每小时调用上限调高（默认 30 次/小时，消息和例程共用这个额度）。

## 用法

### 1. 子代理模式（推荐：正常聊天直接派活）

插件默认向 AstrBot 主模型注册 3 个 `llm_tool`，平时不用敲 `/ask`，直接像跟总管聊天一样提需求即可：

- `openbot_list_agents`：查看本机哪些 OpenBot 子代理在线、各自在途任务数、本小时投递数及分工提示
- `openbot_delegate`：同步派活给指定（或默认）OpenBot 子代理，拿回结果由 AstrBot 主模型整理回复；若超过 `subagent.sync_timeout_seconds`（默认 **90 秒**，以 WebUI 配置为准）会自动无缝转后台继续等待并推送结果
- `openbot_delegate_async`：直接派发长任务到后台（支持 `agent="all"` 并发），完成后自动发回会话

### 2. 手动命令（快捷直达）

    /ask <问题>            交给默认智能体（配置里的 target_agent）
    /ask @AgentB <问题>      指定智能体
    /ask all <问题>        问所有开启 Local scripts 的智能体（默认仅管理员、并发上限 3）
    /ask status            查看 OpenBot 连接状态和可用智能体列表
    /ask umo               查看当前会话 UMO（主动推送时要用）
    /ask tasks             列出当前会话进行中的任务（编号、助手、已耗时、状态）
    /ask last              取回当前会话最近一次任务的结果（或当前状态）
    /ask cancel [编号|all] 停止当前会话在途任务轮询（并尝试调用中断）
    /ask diag              显示最近 10 次投递耗时/状态、本小时已投递次数、回调健康摘要

`/ask @名字` 或默认目标没找到/未开 `Local scripts` 时会明确报错提示，不再静默改派给其他智能体。`@小` 等模糊匹配命中多个助手时会列出全部候选供二次确认。

## 权限

**默认只有 AstrBot 管理员能用这个插件**，避免群里任何人都能指挥你本机的 OpenBot。

配置项（`bridge_general` 分组）：

| 配置 | 说明 |
| --- | --- |
| `only_admin` | 默认 `true`，仅管理员可用 |
| `allowed_sender_ids` | 发送者 ID 白名单，命中即放行 |
| `allowed_umos` | 会话 UMO 白名单，命中即放行 |
| `target_agent` | 默认智能体名字或 ID，**默认留空（自动选唯一可用）**，兼容老配置 |
| `forward_all` | 开启后，指定会话的所有普通消息都转给 OpenBot |
| `forward_umos` | 上面那条模式生效的会话列表 |
| `forward_group_require_at` | 群聊转发模式下，仅被 @ 时才转发（默认 `true`，防闲聊刷额度） |
| `user_cooldown_seconds` | 同一用户两次投递的冷却秒数（默认 0，不限制） |
| `max_concurrent_per_umo` | 同一会话并发在途任务上限（默认 3） |
| `max_all_targets` | `/ask all` 与 `openbot_delegate_async(agent="all")` 的最大目标数（默认 3，仅管理员可用） |
| `dedup_window_seconds` | 防重复投递时间窗（默认 45s，按 umo+agent+text_hash 去重） |

配置项（`openbot` 分组）：

| 配置 | 说明 |
| --- | --- |
| `automation_dir` | 留空自动探测 |
| `timeout_seconds` | 主超时（默认 600s），到达后进入低频续等 |
| `timeout_grace_seconds` | 低频续等宽限期（默认 1800s），期间每 15~30s 轮询一次 |
| `poll_interval` | 轮询基础间隔（默认 1.5s，**最小 0.5s**） |
| `poll_interval_max` | 自适应退避上限（默认 5.0s） |

配置项（`subagent` 分组）：

| 配置 | 说明 |
| --- | --- |
| `enable_subagent_tools` | 是否注册 3 个 LLM 工具（默认 `true`） |
| `sync_timeout_seconds` | 同步等待上限（默认 **90s**，**最小 10s**，受 AstrBot 120s 硬超时制约） |
| `sync_hard_cap_seconds` | 同步等待硬上限（默认 100s） |
| `routing_hint` | 分工提示文本（传给主模型参考） |

配置项（`callback` 分组）：

| 配置 | 说明 |
| --- | --- |
| `enable_tool_callback` | 启用反向工具回调（默认 `true`） |
| `port` | 本机监听端口（默认 16185，冲突自动换端口） |
| `blocked_tools` | 额外屏蔽的工具名列表（除 `openbot_*` 强制屏蔽外） |
| `allow_management_ops` | 允许管理类写操作（MCP 增删/启停、技能创建改删、跑脚本），默认 `true` 兼容旧流程；设 `false` 返回 403 |
| `require_delete_confirm` | 删除技能需显式 `confirm=true`（默认 `true`，删除前自动归档备份） |
| `tool_call_timeout_seconds` | 单次工具调用超时（默认 120s，超时返回 504） |
| `skill_script_concurrency` | 技能脚本并发上限（默认 2） |

放行规则：管理员、`allowed_sender_ids` 命中、`allowed_umos` 命中，三者任一即放行。把 `only_admin` 关掉且两个白名单都留空，则所有会话都能用。

## 行为细节（v1.5.0 重点增强）

- **在途任务持久化与重载续跑**：投递记录落盘到 `plugin_data/astrbot_plugin_openbot_bridge/tasks.json`，插件 `initialize()` 时自动扫描未完成任务恢复轮询，重载不丢任务。
- **超时低频续等**：主超时（600s）到达不判死，提示「仍在后台运行（任务号 `#xxxx`），完成后会自动发回，可用 `/ask last` 或 `/ask cancel` 管理」，随后按 15~30s 低频继续等待至 `timeout_grace_seconds`（默认 1800s）。
- **按 UMO+agent_id 串行排队**：同一会话发给同一智能体的多条消息排队依次投递，防止乱序和并发撞文件；不同会话或不同智能体仍并发。
- **防重复投递**：按 `(umo, agent_id, text_hash)` 做 `dedup_window_seconds`（默认 45s）窗口去重；若命中正在跑的任务直接复用该投递并返回提示。
- **额度与并发护栏**：记录滑动 1 小时投递计数与每会话并发数；`/ask all` 与 `openbot_delegate_async(agent="all")` 限制 `max_all_targets`（默认 3）且仅管理员可用。
- **会话发送锁 + 间隔重试 + 媒体发送**：`push_text` / `push_media` 按 `umo` 加 `asyncio.Lock` 串行发段，段间停 0.5s，单段失败重试一次，仍失败时在会话末尾补一句「另有 N 段发送失败」；支持通过 AstrBot 4.30.4 原生 `Image.fromFileSystem` / `File` / `Record` 发送本地图片/文件/语音。
- **多智能体并发先到先推**：`/ask all` 与 `openbot_delegate_async(agent="all")` 改为 `asyncio.as_completed`，谁先答完谁先推回 QQ，不再被最慢的一个卡住。
- **轮询自适应退避 + 抖动**：从 `poll_interval` 起始，15 秒后逐步放宽到 `min(poll_interval_max, 5.0)` 并带 ±15% 抖动；`/pending` 改为每 4 次轮询探测一次，并用内容指纹去重（指纹变化时再次触发提醒，不再是一次性布尔开关）。
- **连接缓存**：`url`/`token` 文件按 `st_mtime_ns` 内存缓存，避免每次轮询重复同步读盘；遇连接错误或 401 时强制清缓存重读再试。
- **智能体列表 30s TTL 缓存**：`_list_agents` 增加内存缓存，`force_refresh=True` 可绕过。
- **代码块围栏感知分段**：`split_text` 升级为在 ``` 代码块外部的换行处切分；若单个代码块本身超长，则在分块结尾闭合 ``` 并在下一块开头重开 ```lang，避免 QQ 里代码块被拦腰斩断。
- **审批提醒去重降频**：内容指纹哈希（prompts+approvals+browserTakeovers 稳定排序 SHA256 短码）去重，指纹变化才再次提醒，不再一次性布尔开关。
- **结构化日志 + 审计日志**：落盘到 `plugin_data/astrbot_plugin_openbot_bridge/logs/`（按天轮转），带 `correlation_id`（复用 `delivery_id` 短码），绝不记录 token/密钥。
- **回调安全加固**：
  - `client_max_size=4MB` + 仅允许本机 Host 头 + 并发信号量 16
  - `allow_management_ops` 开关控制写操作
  - `require_delete_confirm` 二次确认删除技能
  - `write_file` 覆盖前自动留 `.bak`，`delete` 归档备份到 `backups/skills/`
  - `run_skill_script`：环境变量白名单、Windows `taskkill /T` 清理进程树、并发信号量
  - 所有写操作/脚本执行/工具调用写入 `audit.jsonl`
  - 取消无条件伪造管理员：`_SyntheticEvent` 默认 `is_admin() == False`、`role = "member"`；真实事件按 `umo`/`task_token` 显式绑定，10 分钟过期
  - 关闭时清理自建的 `astrbot_callback/url` 与 `token` 文件（仅匹配当前实例时删除）

## 回传方式：relay / direct / silent（v1.6.0）

后台任务、子代理工具、`/v1/im/send` 都能指定「结果怎么回到用户眼前」：

| 方式 | 用户看到什么 | 用在哪 |
| --- | --- | --- |
| `relay`（默认） | 主代理用自己的口吻说的话 | 后台/异步任务、汇报类推送 |
| `direct` | 插件拼的「【伙伴名 #号】+ 原文」 | 旧行为，需原文一字不改时 |
| `silent` | 什么也不发，只写进对话上下文 | 纯记录、不想打扰用户 |

`relay` 的全流程：

```
后台任务完成
   ↓ 在会话锁内唤醒宿主主代理（不走事件队列，不抢对话）
宿主主代理看到一份「伙伴私信 · 用户本人还没看到」的报告
   ↓ 自己判断
值得说 → 用主代理自己的口吻发给用户
不值得 → 回 [NO_REPLY]，一个字节都不发
```

- 她需要附图/语音时，可用 `send_message_to_user` 直接发本地文件。
- 拿不到会话（正忙 / 宿主版本太旧 / 模型报错）时按 `subagent.relay_fallback_to_direct`（默认开）退回 direct。

## OpenBot 主动推送回 IM（v1.5.0 全面升级）

智能体跑完长任务、或者你想让它主动说话时，用 `astrbot_push.ps1`（开发目录与 `%USERPROFILE%\OpenBot\Shared\` 保持 100% 同步）：

**纯文本（OpenAPI 降级，需 API Key）：**

    powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 `
      -Umo "aiocqhttp:FriendMessage:123456" `
      -Text "任务完成了，结果如下"

**纯文本（本地回调，无需 API Key，自动分段、重试）：**

    powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 `
      -Umo "aiocqhttp:FriendMessage:123456" `
      -Text "任务完成了，结果如下" `
      -UseCallback

**发图/发文件（仅本地回调支持，无需 API Key）：**

    powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 `
      -Umo "aiocqhttp:FriendMessage:123456" `
      -Image "C:\a.png" -AttachFile "C:\b.zip"

**读取文本文件内容发送（兼容旧用法）：**

    powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 `
      -Umo "aiocqhttp:FriendMessage:123456" `
      -File "C:\path\report.md"

**指定 API Key 文件（对齐 astrbot_cmd.ps1）：**

    powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 `
      -Umo "..." -Text "内容" -ApiKeyFile "C:\path\key.txt"

**参数完整表：**

| 参数 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `-Umo` | string | 必填 | 目标会话 UMO |
| `-Text` | string | "" | 要发送的文本内容 |
| `-File` | string | "" | 读取并以纯文本形式发送的文件路径（UTF-8） |
| `-Image` | string[] | @() | 本地图片文件路径，支持数组；走本地回调 |
| `-AttachFile` | string[] | @() | 作为 QQ 文件附件发送的本地文件路径；走本地回调 |
| `-BaseUrl` | string | http://127.0.0.1:6185 | AstrBot HTTP API 基址（仅 OpenAPI 降级用） |
| `-ApiKey` | string | $env:ASTRBOT_API_KEY | AstrBot OpenAPI Key（im 权限） |
| `-ApiKeyFile` | string | "" | OpenBot Vault 密钥文件路径，优先于 `-ApiKey` 和环境变量 |
| `-ChunkSize` | int | 1800 | 文本分段上限（字符） |
| `-Retry` | int | 3 | 单段失败重试次数 |
| `-RetryDelaySec` | int | 2 | 重试间隔秒数 |
| `-UseCallback` | switch | 自动判断 | 显式强制走本地回调；未提供 Key 或传了 Image/AttachFile 时自动开启 |

**优先通道与降级逻辑：**

1. **本地回调**（`POST /v1/im/send`）：`-UseCallback`、或未提供 `ApiKey`/`ApiKeyFile`、或传了 `-Image`/`-AttachFile` 时自动选择。
   - 发送 JSON：`{"umo": $Umo, "text": $message, "images": [...], "files": [...]}`，Bearer 鉴权
   - 想让她用自己的口吻转述时，加 `"delivery_mode": "relay"`（可再配 `sender_name`、`relay_hint`）；只记录不出声用 `"silent"`
   - 长文本按 `-ChunkSize`（默认 1800）代码块围栏感知切块
   - 段间停 500ms，单段失败按 `-Retry`/`-RetryDelaySec` 重试
   - 401/连接失败时重读一次 url/token 再试

2. **OpenAPI**（`POST /api/v1/im/messages`）：仅纯文本，有 Key 且未强制回调时使用。
   - 相同分段、重试、间隔策略

## 反向调用 AstrBot 插件与指令（v1.5.0）

配合 `mcp/astrbot_mcp_server.py（可同步至 %USERPROFILE%\OpenBot\Shared\astrbot_mcp_server.py）` 接入 OpenBot MCP 后，OpenBot 子代理可直接用以下工具：

### 方案 1（反向工具回调 + MCP，本地回调，无需 OpenAPI Key）

- `astrbot_list_tools` / `astrbot_describe_tool` / `astrbot_call_tool`：插件工具与 MCP 工具统一列举、Schema、调用
- `astrbot_list_mcp_servers` / `astrbot_call_mcp_tool` / `astrbot_manage_mcp_server`：MCP 服务列举、直调、管理
- `astrbot_list_skills` / `astrbot_read_skill` / `astrbot_run_skill_script` / `astrbot_create_skill` / `astrbot_manage_skill`：技能全生命周期
- **v1.5.0 新增**：`astrbot_call_tool`、`astrbot_call_mcp_tool` 支持 `umo` 参数消除跨会话串号；`astrbot_manage_skill` 支持 `confirm` 参数配合 `require_delete_confirm`。

### 方案 2（OpenAPI `/` 指令执行与主动推送）

- `astrbot_run_command`：执行明确的 `/` 插件指令（禁止 `/ask` 等桥接指令防套娃）
- `astrbot_send_im`：**v1.5.0 全面升级**：优先走本地回调 `POST /v1/im/send`（支持 text/images/files、1800字围栏分段、0.5s间隔、重试，**无需 OpenAPI Key**）；回调不可用时自动降级到 OpenAPI `POST /api/v1/im/messages`（纯文本、同等分段重试）。支持 `api_key_file` 参数对齐 Vault 取密钥。

## 已知边界

- 本机接口面向单个智能体，不能直接往 OpenBot 的群组频道发消息；需要协作时由目标智能体自己转交。
- Local scripts 的接口只监听 `127.0.0.1`，别的电脑访问不到。
- 智能体如果要问你问题或等你审批，插件会把状态如实转达，你在 OpenBot 里回答即可。
- 每小时调用上限是消息和例程共用的，批量转发前留意额度。
- v1.5.0 要求 AstrBot ≥ 4.30.4（多模态发送段原生支持）。
- `relay` 需要当前 UMO 已有对话，且宿主的 `build_main_agent` 可用；不满足时自动退回 `direct`（不会新建会话）。
- `relay` 是「唤醒主代理跑一轮」，会消耗主模型额度；`silent` 不花发送额度但仍会写上下文。
- `silent` 依赖 `bridge_general.sync_push_to_context`；如果全局关掉了上下文同步，`silent` 就等于什么都不做。

## 开发与测试

```bash
# 语法检查
%LOCALAPPDATA%\AstrBot\backend\python\python.exe -m py_compile main.py
%LOCALAPPDATA%\AstrBot\backend\python\python.exe -m py_compile bridge\utils.py
%LOCALAPPDATA%\AstrBot\backend\python\python.exe -m py_compile bridge\client.py
%LOCALAPPDATA%\AstrBot\backend\python\python.exe -m py_compile bridge\tasks.py
%LOCALAPPDATA%\AstrBot\backend\python\python.exe -m py_compile bridge\callback.py

# 导入检查
%LOCALAPPDATA%\AstrBot\backend\python\python.exe -c "import main; print('OK')"

# PowerShell 脚本语法校验
powershell -NoProfile -Command "& { . 'astrbot_push.ps1' -Umo 'test' -Text 'x' }" 2>&1 | head -1
```