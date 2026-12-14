# Changelog

本文件记录 `mt-pipeline` 的重要版本演进与缺陷修复。

## [0.3.0] - 2026-12-14

### Added
- **钉钉专属控制群全流程闭环（`dingtalk_bot.py`）**：
  - 支持在钉钉群内通过「引用回复机器人通知」或 `#编号` 短指令完成整条研发生命周期流转（录单、方案续聊/新会话、选产品/测试、吸收产品回复、批准、调预算/工具上限、切引擎/模型、修复/忽略、预检/交付、拉评审/合并修复、继续/中止/重跑）。
  - 支持群自定义机器人 Webhook（关键词/加签）从左侧独立账号发出全部系统回复与通知；默认按 Markdown 章节分段发全文并附全屏排版阅读页（`/api/tasks/{id}/docs/{kind}`），彻底避免用本人账号刷屏发文件。
  - 钉钉与 Web 全部 8 个回复/反馈输入框统一支持图文混排（粘贴/拖拽/上传截图、`dws download-media` 落盘供 AI 看图）。
- **网页内实景证据画廊 & PDA 真机按需实时看屏**：
  - 新增 `/api/tasks/{id}/evidence`（支持 `dt40/`、`dt50/` 等子目录递归扫描与路径穿越校验），自测阶段运行面板自动每 3 秒刷新最新 PDA/PC 截图，并在「本地自测」卡片内嵌常驻画廊。
  - 新增 `/api/live/adb/devices` 与 `/api/live/adb/screen`（0.8s 防并发缓存），支持一键选择在线 PDA 设备按需每 1.5s 串行实时看屏或抓单帧，关闭面板/切任务/切标签页自动停止，零后台开销。
- **实时运行可观测性与全阶段引擎切换**：
  - AGY 切换为 `--output-format stream-json` 流式输出；解析 `update_focus`、`update_steps`（高亮 `in_progress` 步骤进度）、`run_command` 的 `toolSummary` 并自动标注 `[PDA真机]` / `[PC浏览器]` / `[本地服务/接口]` / `[构建/单测]` 场景标签。
  - Web 与钉钉支持按任务按阶段随时切换 CLI 引擎与模型（切换引擎自动清理对应阶段 `session_id` 防跨引擎 `--resume` 崩溃）；顶部套餐额度与仓库池默认折叠预览。
  - 新增 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 完整系统架构文档与 Mermaid 状态机/时序图。

### Fixed
- **Gradle / Android WSL2 `BUILD_TEST` 门禁全链路修复**：
  - 新增项目级 `build_env`（支持独立 `JAVA_HOME` / `ANDROID_HOME` 与旧版 Gradle JDK 8 自动探测），兼容 git `100644` 无 `+x` 权限的 `gradlew`（自动改用 `sh ./gradlew`）。
  - Linux 下零污染兼容 `build.gradle` 中的 Windows 盘符 `storeFile`（临时目录 + Gradle `-I init.gradle` 动态覆盖 `buildFileName`，业务仓库 0 改动）。
  - 新增 `parse_gradle_junit_counts()` 解析 `**/build/test-results/**/TEST-*.xml`，补齐 Gradle 单测真实计数与防假绿灯校验。
- **独立审查分级与问题清单精准提取**：修复 `parse_review_verdict()` 将 `**[P0 阻断]** 无。` 误计为 `P0=1` 的问题，兼容分组标题与单行标签并提取结构化 `issues` 明细直接置顶展示于通知卡。
- **MR 草稿防吞稿与 `/mr` 标准草稿预览**：
  - Claude 只读模式禁用 `ExitPlanMode,EnterPlanMode`，并在 `run_engine` / `_stage_draft_mr` 保留 `assistant_chunks` 兜底回捞前序完整 JSON，空草稿直接阻断进入闸门 B。
  - 自动落盘标准 `docs/mr-draft.md` 与 `/api/tasks/{id}/docs/mr_draft` 阅读页；闸门 B 钉钉卡片直接预览 Commit 信息、MR 标题、MR 描述、禅道备注与交付证明，不再刷屏展示几十行文件路径；`预览`（dry-run）失败保持在闸门 B 不打成 `FAILED`。
- **防串单、防覆盖与稳定性加固**：
  - 钉钉引用回复若遇到 `quotedMessage` 延迟未回填自动延后 1 拍并硬拦截防串单；`FAILED` 状态支持直接回复「继续」。
  - `detect_quota_or_rate_limit_error()` 拦截 `exit_code=0` 的限额提示，防止覆盖已有 `plan.md`；扩展 AGY 启动期偶发网络/TLS EOF 3 次自动重试；方案续聊按真实 `session_id` 精确统计「第 X 次会话 · 第 Y 轮」。

## [0.2.1] - 2026-12-14

### Fixed
- **产品沟通草稿缓存失效修复**：前端 `getEffectivePqaDraft()` 改为同时追踪 `inq.id`、`updated_at` 与 `_contentDirty`，方案多轮续聊更新后自动同步最新业务待确认草稿，并在 `chatPlan()` 启动时主动清缓存；发送确认弹窗增加正文预览，彻底避免误发旧版问题清单。
- **私聊/群聊默认尾注自适应**：新增 `adapt_draft_content_for_channel()`，按实际点击渠道（`dm` / `group`）自动切换系统默认尾注，解决点击私聊发送时正文末尾仍出现“直接发群里”的问题。
- **公开仓库脱敏与配置解耦**：将 `config.yaml` 纳入 `.gitignore`，新增 `config.example.yaml`；内网域名、钉钉表格/字段 ID、项目契约与关键词推断全部抽离至配置，前端项目列表改为由 `/api/health` 动态渲染。

## [0.2.0] - 2026-12-12 ~ 2026-12-14

### Added
- **GitLab MR 评审意见闭环（`mr_watch.py`）**：
  - 交付后自动登记分支 open MR，后台 0 AI 额度定时轮询非本人未解决评论，MR 合并/关闭后自动停轮询并提示释放仓库槽位。
  - 支持多条评论批量打包合并修复（1 次 AI + 1 次编译，修完停在闸门 B，绝不自动 push）、自动模式静默防抖窗口（`quiet_window_sec`）、运行中不打断队列保护。
  - 内置 `max_retries`、`escalate_after_min` 与单任务总预算三重熔断升级叫人机制。
- **本机项目标准化契约 + 交付证明（Proof of Work）核验**：
  - `config.yaml` 新增 `projects` 配置段集中管理构建命令、构建锁策略、本地启动脚本与项目红线。
  - 新增 `evaluate_proof_of_work()`，在闸门 B 置顶展示构建单测、自测实证、独立审查与备注红线 4 项核验卡（支持软/硬门禁切换）。
- **跨阶段清上下文（Fresh Context）分层策略**：
  - 同阶段小纠偏保留 `--resume` 省额度；独立审查 P0 打回、人工自测打回、MR 评审修复及第 2 轮构建失败默认切全新会话喂入精炼上下文包（方案 + 真实 diff + 精确问题清单），支持页面勾选覆盖。
- **需求覆盖与越界改动检查（Spec-vs-Diff Drift Check）**：
  - 0 额度预检方案未提及的非测试改动文件；增强独立审查提示词与判定器，识别 `[缺失]`/`[偏离]`/`[越界-阻断]` 并触发人工决策门禁。
- **费用/轮次硬熔断与跨单文件冲突预警**：
  - `claude` 透传 `--max-budget-usd`，三引擎流式循环统一按 `max_tool_calls` 与增量费用实时熔断（含 `--resume` 会话历史费用水位扣减，避免重复计费与结果收尾误杀），支持单任务总预算上限与页面临时调额。
  - 新增跨单并发改同文件 0 额度预警，在闸门 A、编码完成、闸门 B 高亮提示重叠文件与对方任务号。
- **AI 套餐额度只读仪表盘（`quotas.py`）**：
  - 支持 Claude OAuth 与 AGY CLI 套餐额度只读缓存展示、防 429 保护间隔与前端刷新周期切换。
- **技术/业务问题自动分流与产品钉钉问答（`product_qa.py`）**：
  - 从方案自动拆分技术待定与业务待问产品问题，支持钉钉项目表查产品/测试同事、建专项群或私聊发送、5 分钟 0 额度轮询回读回复并自动续聊更新方案。

## [0.1.0] - 2026-12-10 ~ 2026-12-11

### Added
- **8 阶段研发自动化流水台初版**：
  - 状态机引擎（`intake → analyze → implement → build_test → selftest → review → draft_mr → deliver`）与 SQLite 持久化、在线列迁移。
  - 禅道 Task/Bug 拉取与个人待办池批量入台。
  - 独立仓库池分配与脏工作区保护。
  - 多引擎无头执行器（`claude` / `agy` / `codex` / `mock`）、`events.jsonl` 结构化轨迹、SSE 实时推流与一键终端接管命令。
  - 确定性 `BUILD_TEST` 构建锁与 Surefire 防假绿灯门禁、三档自测模式（`unit_only` / `auto_local` / `manual_local`）、独立审查 P0 阻断决策与闸门 B 逐文件勾选交付。
