# 变更日志

所有重要变更均记录于此。格式基于 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.0.0/)，版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

## [1.8.3] - 2026-12-29

### 修复与安全加固

- **多伙伴批次按会话严格隔离（`bridge/batcher.py`）**：批次缓存改为 `(umo, batch_id)` 复合键，消除不同会话碰巧复用同一 `batch_id` 时的串台风险，保留同批首个终态起表、整批立即汇总与迟到单发机制。
- **任务提交与限流原子化（`bridge/tasks.py`）**：为提交前冷却、去重、活动上限校验、投递与状态登记增加统一提交锁，防止并发请求绕过上限或重复派单；取消操作仅作用于活动态任务，不再误改终态记录；短号检索精确匹配优先并拒绝歧义前缀。
- **回调管理接口门禁统一与脚本运行收口（`bridge/callback.py`）**：将 MCP 连通性测试（`action=test`）纳入统一的 `allow_management_ops` 门禁，拒绝时写审计日志且零副作用；技能写操作严格校验布尔参数并在备份失败时 fail-closed；为技能脚本新增 stdout/stderr 各 2MB 硬上限、超时/取消清理进程树及敏感环境变量过滤。
- **回传超时语义与失败状态诚实上报（`bridge/relay.py`、`bridge/client.py`）**：区分等锁忙碌与执行超时并共享全程总截止时间；宿主主代理回复但未执行任何实际发送动作时如实返回失败，不再静默吞丢结果；面板探活不可达时明确展示「探测失败」。
- **布尔/数值配置解析与脱敏强化（`bridge/utils.py`、`bridge/inbound.py`、`bridge/dashboard.py`）**：统一迁移至严格类型解析，修复 `bool("false")` 误判及 `0` 配置值被默认值吞掉的问题；扩展日志脱敏规则覆盖常见 Token、密钥与裸 JWT。
- **配套 MCP 服务端加固（`astrbot_mcp_server.py`）**：限制 `api_key_file` 读取范围至受控根目录并校验体积上限；长文本智能分段逐行跟踪代码块围栏，切分后自动闭合与重开语言标签；命令执行支持规范化防绕过与自定义黑白名单。

## [1.8.2] - 2026-12-25

### 优化

- **独立可视化管理面板全面翻新（`views/dashboard/index.html`）**：升级为深石板暗色与温润浅灰亮色双主题，采用湖青主色与晴蓝语义分层，新增紧凑品牌顶栏、手动深浅主题切换（与宿主主题实时联动）、`tabular-nums` 四联 KPI 概览条与现代圆角分段标签栏，全量采用统一描边内联 SVG 图标并优化窄屏响应式排版。
- **原生插件配置弹窗体验升级（`_conf_schema.json`）**：补全高级分组折叠（`collapsed`）、开关联动显隐（`condition`）、中文选项标签（`labels`）、数值滑块（`slider`）与重点开关高亮提醒（`obvious_hint`），所有配置键名与默认值保持 100% 向下兼容。

## [1.8.1] - 2026-12-18

### 修复

- **统一使用 AstrBot 官方日志记录器（`bridge/callback.py`、`bridge/tasks.py`）**：移除标准库 `logging` / `logging.getLogger(__name__)` 兜底回退，全部模块统一仅通过 `from astrbot.api import logger` 输出日志，符合 AstrBot 插件市场审核规范。

## [1.8.0] - 2026-12-18

### 新增

- **独立可视化管理面板（`views/dashboard/index.html`、`bridge/dashboard.py`）**：按 AstrBot 官方视图规范在后台新增「扩展功能 → OpenBot 桥接面板」，自适应深浅主题，采用多列紧凑卡片网格与分适配器分组布局。
  - **OpenBot 助手自动检测与点选**：实时拉取本机已开启 Local scripts 的 OpenBot 助手，卡片展示在途任务数与例程数，支持一键设为默认目标助手、清空默认、探测连通性与配置子代理分工提示。
  - **群频道与会话权限可视化选择**：自动扫描 AstrBot 本机已接入的群聊、频道与私聊会话（支持按适配器与群/私聊筛选，并支持手动补录新群 UMO），一键切换「放行白名单」与「全量转发」，告别手抄 UMO。
  - **回传策略与任务监测**：可视化配置异步回传模式（`relay / direct / silent`）、夜间免打扰、进度心跳、入站上下文与限流护栏，实时查看在途/近期投递记录并一键取消卡住任务。
- **宿主同步群聊直连（`POST /v1/host/chat`、`RelayDispatcher.ask`、`astrbot_host_chat`）**：支持 OpenBot 群聊成员以只读方式直连 AstrBot 宿主主代理本体，共享真实人格与当前对话记忆，直接返回正文且绝不向 IM 刷屏、默认不改写原 1对1 聊天历史与前缀缓存。

## [1.7.1] - 2026-12-14

### 优化与修复

- **修正 `/ask diag` 懒加载误导文案（`bridge/client.py`、`main.py`）**：`connection_info()` 新增无副作用的 `url_file_exists` / `token_file_exists` 文件就绪探测（仍绝不读取或暴露令牌）；热重载后尚未发出首次请求时，诊断页准确显示「待首次请求加载（url/令牌文件已就绪）」，仅在文件确实缺失时才提示未找到。
- **过滤入站摘要中的 `<system_reminder>` 系统标签（`bridge/inbound.py`）**：新增 `strip_system_tags()`，在组装 `[近期对话摘要]` 与 `[引用消息]` 前自动剔除宿主注入的 `<system_reminder>` / `<system-reminder>` 标签块（含多行），避免挤占摘要字数预算；纯标签消息自动跳过。

## [1.7.0] - 2026-12-14

### 新增

- **入站上下文与媒体自动附带（`bridge/inbound.py`）**：`openbot_delegate`、`openbot_delegate_async` 与 `/ask` 派单时自动附上三段内容。
  - **引用消息**：从 `Reply` 组件取文字与发言人（`message_str` 为空时遍历 `chain` 拼占位），嵌套媒体一并合并去重。
  - **媒体本机路径**：图片 / GIF 动图 / 文件 / 语音 / 视频统一落盘并给出**绝对路径**；GIF 按后缀与 `GIF87a`/`GIF89a` 魔数判定；下载一律套 `asyncio.wait_for`（媒体 15 秒、文件 30 秒），失败只写一行「下载失败/已过期」，绝不阻断派单。
  - **近期对话摘要**：只读快照（`get_curr_conversation_id` + `get_conversation(create_if_not_exists=False)`），不新建会话、不抢会话锁、不写对话；跳过 system/tool、带 `tool_calls` 的助手消息、`_no_save` / `_turn_continuation`、思考链与 base64 长串，以及插件自己注入的回传块；敏感赋值一律打码。
  - **零侵入**：三个开关全关，或本次无引用、无媒体、无历史时，派单文本与 v1.6.0 完全一致。
- **长任务进度心跳**：`TaskRecord` 新增 `progress` / `progress_updated_at` / `progress_history` / `last_progress_notify_at`（老 `tasks.json` 自动补默认值）；新增回调 `POST /v1/tasks/{task_id}/progress`（默认只落盘不发 QQ，`notify=true` 且配置允许时节流提醒）；新增 LLM 工具 `openbot_task_status`；`/ask tasks` 与 `/ask last` 展示进度与耗时。
- **多伙伴批次合并汇报（`bridge/batcher.py`）**：relay 模式下同批多任务（共享 `batch_id` 且 `expected_count > 1`，如 `agent="all"`）汇聚成一份结构化汇总一次性唤醒宿主主代理；汇聚窗口从**第一个任务进入终态**才开始倒计时，整批到齐立即汇总，迟到结果照常单条投递绝不丢；单任务零延迟直出；停机时已完成的批次静默留档。
- **夜间免打扰**：`quiet_hours_enabled` / `quiet_hours_range`（支持跨午夜）/ `quiet_hours_exempt_urgent`；命中时段且非紧急时，批次汇总、单任务 relay、`push_media` relay 与 `/v1/im/send` 的 relay 自动降级为 silent，并标注 `[免打扰时段已静默留档]`；`/ask` 直发不受影响。
- **MCP 配套**：`astrbot_report_progress(task_token, stage, detail, percent, notify, umo)`（只走本机回调，绝不降级 OpenAPI）；`astrbot_send_im` / `astrbot_whisper` 新增 `urgent`。

### 配置

- 新增 `inbound`、`progress`、`batcher` 三个配置分组与 `callback.progress_enabled`；未改动任何旧键名与默认值。

## [1.6.0] - 2026-12-14

### 新增

- **三种回传方式（`delivery_mode`）**：后台任务、子代理工具、`/v1/im/send` 都可以指定结果怎么回到用户眼前。
  - **`relay`（新的默认值）**：先私信唤醒宿主主代理（宿主主代理），把报告交给她，由她**用自己的口吻**决定怎么说；她觉得不值得打扰用户就回 `[NO_REPLY]`，系统一个字节都不发；需要附图/语音时可用 `send_message_to_user` 直接发本地文件。
  - **`direct`**：插件直接把原文发到会话，v1.5.x 的旧行为，完全向后兼容（老任务记录没有该字段时也按 direct 处理）。
  - **`silent`**：只把内容写进对话上下文，**绝不发 QQ、绝不降级成直发**，适合纯记录。
- **`subagent.async_delivery_mode`**（默认 `relay`）：异步/转后台投递的默认方式；LLM 工具 `openbot_delegate` / `openbot_delegate_async` 新增可选 `delivery_mode` 参数可单次覆盖。
- **`/v1/im/send` 新增字段**：`delivery_mode`（`relay`/`direct`/`silent`，默认 `direct`）、`sender_name`（报告来源的伙伴名）、`relay_hint`（单次补充提示）；响应新增 `delivery_mode`、`deferred`、`relayed`、`fallback_used`、`synced`。
- **`subagent.relay_fallback_to_direct`**（默认 `true`）：relay 拿不到执行权（会话长期占用、宿主版本太旧、模型报错）时自动退回 direct，保证结果不丢。
- **`subagent.relay_max_chars`**（默认 `4000`，范围 `200~16000`）/ **`relay_timeout_seconds`**（默认 `120`，范围 `15~600`）：报告截断上限与单轮等待上限。
- **`subagent.relay_hint`**（默认空）：每次私信唤醒都附带的额外要求。

### 稳定性

- **不抢会话**：relay 与宿主主代理共用 `session_lock_manager` 会话锁，串行执行，避免她这轮写历史时报 `ConversationConflictError`；`/v1/im/send` 专用 `defer_if_busy`，探测 0.05 秒就返回 `{"ok": true, "deferred": true, "mode": "relay"}`，实际投递在后台排队（最长 600 秒）。
- **不新建会话**：当前 UMO 没有对话就直接跳过（或按配置直发），不干扰伙伴插件的窗口初始化。
- **防递归**：relay 构建主代理时摘掉 `openbot_*` / `transfer_to_*` / `maid_*` 工具，并强制 `streaming_response=False`、`call_request_hook=False`、`add_cron_tools=False`、`max_steps≤8`。
- **不污染人设**：relay 指令只写进当轮 `prompt`，绝不改 `system_prompt`。
- **上下文标签区分来源**：背景回传按 `direct` / `relay` / `silent` 分别标 `[OpenBot 后台回传 · 已自动发给用户]`、`[OpenBot 私信回传 · 已由你转述给用户]`、`[OpenBot 静默私聊 · 用户未看到 · …]`。
- **无扰过程**：`silent` / `relay` 模式下不再发「仍在后台运行」「已停止」这类过程提示，由主代理统一说话。

## [1.5.1] - 2026-12-12

### 修复

- **后台回传与主动推送未写入对话上下文**：任务在后台完成后，插件只把回答发到 QQ，AstrBot 的对话历史仍停在「已转后台等待」，用户追问时大模型以为智能体没回话。现在会同步写入当前对话，并在内容前标注 `[OpenBot 后台回传 · 已自动发给用户]` / `[OpenBot 主动推送 · 已自动发给用户]`。

### 新增

- **对话上下文同步**（`bridge_general.sync_push_to_context`，默认 `true`）：后台任务完成（附任务号与原任务摘要）、失败/宽限超时（一行简短原因）以及 `/v1/im/send`、`push_media` 主动推送（正文 + 已发媒体文件名）都会写入当前会话。纯过程提示（转后台低频等待、待办提醒、任务已停止）不写入，避免上下文膨胀。
- **单次同步字数上限**（`bridge_general.sync_context_max_chars`，默认 `2000`，范围 `200~8000`）：超长内容截断并注明「完整内容已发给用户，共 N 字」。
- **`/v1/im/send` 新增可选字段 `sync_context`**（默认 `true`）：调用方可按需关闭单次上下文同步。

### 稳定性

- **写入方式**：优先 `conversation_manager.append_message(content, cid=..., message_id=...)` 以 `role="user"` 写入，不污染助手人设，并在标签中明确标注「非用户新指令」；与宿主主代理共用会话锁排队（空闲立写、忙时延后补写），避免与当前对话回合写历史冲突；`ConversationConflictError` 版本冲突用同一 `message_id` 重试 3 次（同 ID 内容冲突直接跳过）。
- **全部转发模式免污染**：`forward_all`（`kind="forward"`）会话由 OpenBot 接管，不向 AstrBot 对话历史写入回传。
- **旧版兜底**：宿主没有 `append_message` 时回退 `get_conversation` + `update_conversation`，写前检查最近几条防重。
- **无当前对话不新建**：`get_curr_conversation_id` 返回空时直接跳过，避免干扰伙伴插件的新窗口初始化。
- **失败隔离**：上下文同步全链路 `try/except`，任何异常只记日志，不影响原 IM 发送结果与返回值；同内容 60 秒内不重复写入。

## [1.5.0] - 2026-12-11

### 新增

- **模块化架构**：将 2000+ 行 `main.py` 拆分为 `bridge/utils.py`、`bridge/client.py`、`bridge/tasks.py`、`bridge/callback.py` 四大模块，`main.py` 保留入口与导出兼容。
- **在途任务持久化与重载续跑** (`TaskManager`)：投递记录落盘 `plugin_data/astrbot_plugin_openbot_bridge/tasks.json`，保留最近 50 条历史；插件 `initialize()` 自动扫描未完成任务恢复轮询，重载不丢任务。
- **超时低频续等**：主超时（默认 600s）到达不判死，提示任务号并进入 15~30s 低频轮询至 `timeout_grace_seconds`（默认 1800s），配合 `/ask last` `/ask cancel` 管理。
- **按 UMO+agent_id 串行排队**：同一会话发给同一智能体的消息排队依次投递，防止乱序；不同会话或不同智能体仍并发。
- **防重复投递**：按 `(umo, agent_id, text_hash)` 做 45s 窗口去重，命中正在跑的任务直接复用投递。
- **额度与并发护栏**：滑动 1 小时投递计数、每会话并发上限、`/ask all` 与 `openbot_delegate_async(agent="all")` 限制 `max_all_targets=3` 且仅管理员可用。
- **会话发送锁 + 间隔重试 + 多模态发送**：`push_text`/`push_media` 按 `umo` 加 `asyncio.Lock` 串行，段间 0.5s，单段失败重试一次；支持 AstrBot 4.30.4 原生 `Image.fromFileSystem` / `File` / `Record` 发送本地图片/文件/语音。
- **多智能体并发先到先推**：`/ask all` 与 `openbot_delegate_async(agent="all")` 改用 `asyncio.as_completed`，谁先答完谁先推回。
- **轮询自适应退避 + 抖动** (`OpenBotClient`)：从 `poll_interval` 起始，15s 后逐步放宽到 `min(poll_interval_max, 5.0)` 并带 ±15% 抖动；`/pending` 每 4 次轮询探测一次，内容指纹去重（指纹变化才再次提醒）。
- **连接缓存**：`url`/`token` 文件按 `st_mtime_ns` 内存缓存，遇连接错误/401 强制清缓存重读。
- **智能体列表 30s TTL 缓存**：`_list_agents` 增加内存缓存，`force_refresh=True` 可绕过。
- **代码块围栏感知分段** (`split_text`)：在 ``` 代码块外部的换行处切分；超长代码块自动闭合重开，避免 QQ 里被拦腰斩断。
- **结构化日志 + 审计日志**：落盘 `plugin_data/astrbot_plugin_openbot_bridge/logs/`（按天轮转），带 `correlation_id`，绝不记录 token/密钥。
- **回调安全加固** (`CallbackServer`)：
  - `client_max_size=4MB` + 仅允许本机 Host 头 + 并发信号量 16
  - `allow_management_ops` 开关控制写操作（MCP 增删/启停、技能创建改删、跑脚本），默认 `true` 兼容旧流程
  - `require_delete_confirm` 二次确认删除技能
  - `write_file` 覆盖前自动留 `.bak`，`delete` 归档备份到 `backups/skills/`
  - `run_skill_script`：环境变量白名单、Windows `taskkill /T` 清理进程树、并发信号量 2
  - 所有写操作/脚本执行/工具调用写入 `audit.jsonl`
  - 取消无条件伪造管理员：`_SyntheticEvent` 默认 `is_admin()==False`、`role="member"`；真实事件按 `umo`/`task_token` 显式绑定，10 分钟过期
  - 关闭时清理自建的 `astrbot_callback/url` 与 `token` 文件（仅匹配当前实例时删除）
- **新增回调端点 `POST /v1/im/send`**：支持 `{"umo","text","images[]","files[]"}`，复用会话锁、围栏分段、0.5s 间隔、媒体发送，**无需 OpenAPI Key**。
- **`astrbot_push.ps1` 全面升级**：新增 `-Image`/`-AttachFile`/`-ApiKeyFile`/`-ChunkSize`/`-Retry`/`-RetryDelaySec`/`-UseCallback`；双通道（优先本地回调、降级 OpenAPI）、代码块感知分段、重试、401 重读 token。
- **`astrbot_mcp_server.py` v1.5.0**：
  - `astrbot_call_tool` / `astrbot_call_mcp_tool` 新增 `umo` 参数消除跨会话串号
  - `astrbot_manage_skill` 新增 `confirm` 参数配合 `require_delete_confirm`
  - `astrbot_send_im` 优先走本地回调（支持 text/images/files、围栏分段、重试、无需 Key），回调不可用自动降级 OpenAPI 纯文本
- **新增 `/ask` 子命令**：`/ask tasks`、`/ask last`、`/ask cancel [编号|all]`、`/ask diag`
- **群聊发言人标签与接管保护**：群聊转发可选附带 `[群聊 发言人: 昵称(ID)]`；`forward_all` 群聊下新增 `forward_group_require_at`（默认 `true`，仅被 @ 才转发）。
- **配置下界钳制**：`poll_interval >= 0.5`、`timeout_seconds >= 10`、`sync_hard_cap_seconds >= 10`、`sync_timeout_seconds >= 10`。
- **模糊匹配歧义提示**：`@小` 等部分匹配命中多个助手时返回歧义列表，不再默默取第一个。
- **命令投递成功后再回复**：`cmd_ask` 先拿到 `delivery_id` 再回「已转给 X（任务 `#xxxx`）」，投递失败直接报错，不再先报假成功。
- **`target_agent` 默认值改为空字符串**：自动选唯一可用，兼容老配置，避免改名误报。
- **`subagent.sync_timeout_seconds` 默认值修正为 90 秒**（README 原误写 180 秒）。
- **打包排除 `__pycache__`**，插件 zip 体积更小。

### 修复

- `_spawn` done 回调现记录 `task.exception()`（排除 `CancelledError`），不再静默吞异常。
- `_request` 对 `429` 和 `5xx` 以及瞬时连接错误增加退避重试，轮询期间不因单次 5xx/瞬断直接中断任务。
- 配置读取钳制下界，防止 `poll_interval=0` 忙循环或负数超时立刻失败。
- `_pick_agents` 模糊匹配歧义处理，避免误派。
- `split_text` 代码块围栏感知，修复长代码块被切断。
- 回调端 `_handle_cb_run_skill_script` 参数校验、Windows 进程树清理、环境变量白名单。
- 回调端 `_handle_cb_manage_skill` 写入前备份、删除前归档、可选二次确认。
- 回调端取消无条件伪造管理员，修复跨会话串号风险。

### 变更

- 插件保持兼容 `astrbot_version: >=4.27,<5`，并在 **AstrBot 4.30.4** 下实测验证原生多模态发送段支持。
- `_conf_schema.json` 新增上述所有配置项，保持原有分组与旧键兼容。
- `metadata.yaml` 版本号升至 `1.5.0`，`help` 补充新命令。

---

## [1.4.1] - 2026-12-10

### 修复

- 修复 `astrbot_push.ps1` 在某些 PowerShell 版本下的语法兼容性问题。
- 修正 README 中 `subagent.sync_timeout_seconds` 默认值文档（实为 90s，文档误写 180s）。
- 优化 `_request` 401 重试逻辑，避免令牌轮换时的竞态。
- 修复 `on_any_message` 下 `forward_all` 模式对以 `/` 开头指令的误拦截边界。

### 变更

- 同步 `astrbot_push.ps1` 到 `<OPENBOT_SHARED>\` 供 OpenBot 侧直接调用。

---

## [1.4.0] - 2026-12-09

### 新增

- **反向工具回调服务**：在 `127.0.0.1:16185` 开启本地 HTTP 回调口，连接信息写入 `%APPDATA%\OpenBot\astrbot_callback`，自动屏蔽 `openbot_*` 工具防止死循环。
- **MCP 桥接工具集**（配合 `astrbot_mcp_server.py`）：
  - `astrbot_list_tools` / `astrbot_describe_tool` / `astrbot_call_tool`
  - `astrbot_list_mcp_servers` / `astrbot_call_mcp_tool` / `astrbot_manage_mcp_server`
  - `astrbot_list_skills` / `astrbot_read_skill` / `astrbot_run_skill_script` / `astrbot_create_skill` / `astrbot_manage_skill`
- **子代理 LLM 工具**（`openbot_list_agents` / `openbot_delegate` / `openbot_delegate_async`）：让 AstrBot 主模型像调子代理一样派活给 OpenBot。
- **OpenAPI 指令执行与主动推送**（方案 2）：
  - `astrbot_run_command`：执行 `/` 插件指令（禁止 `/ask` 防套娃）
  - `astrbot_send_im`：主动推送文本到 IM（需 OpenAPI Key）
- **配置分组重组**：`bridge_general` / `subagent` / `callback` / `openbot` 四大分组，WebUI 友好。
- **权限白名单**：`allowed_sender_ids`、`allowed_umos` 支持非管理员放行。
- **消息转发模式**：`forward_all` + `forward_umos` 支持把指定会话所有普通消息转给 OpenBot。
- **长文本自动分段**：超过 1800 字按换行优先切段发送。
- **等人处理提醒**：智能体等审批/问答/接管浏览器时发一次提醒，继续等待不干等到超时。
- **OpenBot 重启不中断**：每次请求前重读 `url`/`token`，遇 401/连接失败自动重读再试。

### 变更

- 插件最低兼容 AstrBot 版本升至 4.27.0。
- 统一错误提示格式，增加可操作建议。

---

## [1.3.0] - 2026-11-28

### 新增

- `/ask status` 子命令：查看 OpenBot 连接状态与可用智能体列表。
- `/ask umo` 子命令：查看当前会话 UMO。
- `@名字` 路由：`/ask @Kimi 问题` 指定智能体，找不到/未开 Local scripts 明确报错不再静默改派。
- `target_agent` 配置项：默认智能体名字或 ID（默认 `AgentA`）。
- `only_admin` 配置项：默认 `true`，仅管理员可用。
- 长文本分段发送（1800 字上限）。
- 后台任务机制：投递与等待全后台跑，回答好再 `context.send_message` 发回，不占用命令管线。

### 修复

- 修复 OpenBot 连接文件路径在非 Windows 环境下的探测。
- 修复 `asyncio.TimeoutError` 未捕获导致的任务静默失败。

---

## [1.2.0] - 2026-11-20

### 新增

- `astrbot_push.ps1` 脚本：OpenBot 侧主动把消息推回 IM（需 OpenAPI Key）。
- 基础 `/ask <问题>` 命令：交给默认智能体。
- Local scripts 自动读取连接信息（`%APPDATA%\OpenBot\automation\url` 与 `token`）。

---

## [1.1.0] - 2026-11-15

### 新增

- 首个可用版本：AstrBot 消息转发给本机 OpenBot 智能体，回答转回 IM。
- 简单的同步等待与后台回发机制。
- 基础权限控制（仅管理员）。

---

## [1.0.0] - 2026-11-10

### 新增

- 项目初始化，确立双向桥接架构。