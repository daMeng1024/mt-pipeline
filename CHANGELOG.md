# Changelog

本文件记录 `mt-pipeline` 的重要版本演进与缺陷修复。

## [Unreleased]

### Added
- **减少方案、编码、自测、审查之间的反复**：
  - 方案标注涉及外部 API 时，批准前必须授权或确认不授权，网页和钉钉一致。重跑自测时可以补授权。
  - 主流程和标了 `[关键]` 的场景被跳过时不算自测通过，审查后由人工决定补测或接受。
  - 编码自查和审查共用一份检查清单，首轮一次列全问题。审查能看到的代码差异由 2.6 万字符提高到 6 万，未完整展示的文件会列出。返工时完整传入审查报告。
  - 审查意见可以逐条勾选是否返工，P2 默认不勾。提意见改代码时可以指定复测场景。
- **傻妞1号通知上线和 ODC 工单状态**。合并、定时任务开启及上线异常通知只发到「个人工作消息处理」。正式上线登记的工单每 5 分钟按编号查询，状态有变化才发消息，执行成功、执行失败、驳回、取消或过期后分别停止。上线页显示每张工单的状态和通知结果。
- **全部 Master MR 合并后再提 ODC 工单**。正式上线先核验生产 SQL、转正 MR。全部合并后仅通知「个人工作消息处理」，再为仍待执行的 SQL 提单，默认勾选生成回滚备份 SQL。工单提交结果不明时保留记录，重启不会重提。新增定时任务先暂停，合并和配置都完成后的次日 09:00 核验通过才开启，EP、MX 均开启后另发通知。
- **自测失败与审查问题一次汇总**。业务自测失败标红，完成一次只读审查后等待人工决策。失败项须复测通过，忽略审查和强行交付都不能放行。部分可选场景跳过标黄，全部跳过或环境受阻时可断点续测。
- **按本轮实际改动复测**。方案阶段核对并发和旧页面等反例，批准后固定验收编号和预期。返工比较文件内容，有效验证可以复用，页面展示和局部改动按场景复测，高风险或范围不明时完整回归。切换编码引擎或会话失效会补回批准方案、代码差异和已确认的取舍。
- **任务列表简化仓库显示**。已分配的任务只显示实际仓库名，未分配或已全部释放时显示项目名。多个名称用 ` + ` 连接。
- **交付后配置测试 XXL-JOB**。正式交付确认 dev MR 新增每日任务后，分别检查公共测试执行器和 `mttest`。已有同名 Handler 的任务原样保留，缺失的建为暂停。交付结果和轨迹记录两边的任务号或待核对原因。新建测试、EP、MX 任务均回读钉钉群告警和邮件，测试任务不参与生产自动开启。
- **所有仓库的 Master MR 合并后，仅通知「个人工作消息处理」**。提单群只用于接收指令，网页和监听器不再主动推送进度到研发控制群。合并通知包含任务、MR、工单和生产 SQL 核验结果。新增定时任务先暂停，次日北京时间 09:00 核验通过后开启，也可手动开启。EP、MX 均确认开启后再单独通知一次。
- **方案变更联动需求解读和流程图**。批准时检查最新方案和补充要求，有变更才调用 AI。审批前可在「需求解读」手动同步并查看逐次差异。同步失败保留原文，继续编码，任务空闲后可重试。
- **Task 和 Bug 分目录保存**。新 Bug 的文档、附件和上线资料放在 `~/agent-workspace/bugs/`，Task 继续使用 `tasks/`。同号工单按类型分别查找，旧记录沿用已绑定的路径。
- **工作台新增提交遮罩、任务搜索和加载反馈**。提交期间显示操作名称和等待时间，防止重复提交，收到响应后自动解锁。切换任务时显示加载占位，读取失败可重试。窄屏可在队列和详情间切换，验收报告与截图按可用宽度排布。
- **验收备注支持富文本摘要和 Markdown 附件**。确认前可展开检查附件，敏感行会标记隐藏。回读时比对摘要和下载文件，核对失败会阻止上线，重试不重复上传。
- **本人必测任务新增「确认报告并上线」**。验收通过后先预览禅道备注，确认后追加并回读，解除 Master MR 的 Draft 并指派给 `wupy`，合并后按需提 ODC。备注回读不确定时只核对、不重发。历史报告失效或未经确认时，正式上线会被拦截。
- **按钉钉「测试」人员区分必测与选测**。本人负责的流水线任务须在本次交付后验收通过，手动和自动上线共用此检查，只读预检不受影响。其他任务从「更多」选测，测试人待确认时不阻断上线，已上线任务不补验收。
- **交付后新增独立的「10.验收」，上线顺延至「11.上线」**。手动确认测试环境已部署后，在验收区观看 AI 操作，结束后原地查看截图和报告，无需新开窗口或页签。默认仅查询、筛选，扫码需单独勾选。工具权限受限时标记阻塞，并保留可用的操作记录。
- **Codex 执行和额度接入**。首次调用和续聊都沿用阶段沙箱，支持长提示词、实时工具轨迹、工具次数熔断、终端接管和失败保护。顶部额度栏可显示 Codex 剩余百分比及重置时间。Codex 仅上报 token 用量，预算窗口会提示美元上限不适用。
- **自测面板新增默认折叠的「📄 打包 / 本地服务日志」实时尾部预览（`GET /api/tasks/{id}/service-logs`）**：
  - 针对 `agy` 执行 `trade-cloud-local.sh` 期间黑框仅显示 `tool_use` 无法实时看打包/启动进度的问题，新增按 EOF 只读截取最新 64KB 的服务日志接口（支持切换 `lms-*.log` / `gateway-*.log` 等文件与路径穿越拦截，新增 `paths.service_log_root` 默认 `/mnt/d/agent/logs/trade-cloud`）。
  - 在 `6.自测` 实时横幅与阶段卡片内默认折叠展示，展开后自动拉取并支持运行中每 3 秒自动刷新、手动刷新与一键复制 `tail -f` 命令；折叠态 0 轮询 0 开销。
- **全局默认 AI 引擎 / 模型 / 思考强度 / 预算页面配置（`mt_pipeline/engine_defaults.py` + `GET/PUT/DELETE /api/settings/engines`）**：
  - 顶部栏新增 **「⚙️ 全局引擎」** 按钮（任务级「引擎 / 预算」弹窗内同步提供「管理全局默认 ↗」快捷跳转），复用同一套模型稳定 ID 下拉、思考强度联动与红色失配预警弹窗。
  - 持久化至 SQLite `global_settings` 表（绝不改写 `config.yaml`，保留原注释与密钥），支持即时热生效免重启、模型名自动对齐稳定 ID、下线/未知模型 400 拦截及一键恢复 `config.yaml` 默认基线；已单独定制的任务仍保留自身覆盖。
- **编码后原生「✍️ 提意见改代码」定点返工闭环（`POST /api/tasks/{id}/code-feedback` + 钉钉 `#单号 改代码`）**：
  - 在任务顶栏、`7.审查`（含已通过态）、`8.MR草稿`（闸门 B）与 `9.交付` 新增「✍️ 提意见改代码」入口并放开 `DELIVERED` 任务顶栏「指定阶段重跑」限制，无需先推半成品 MR 绕道 GitLab 写评论。
  - 支持多条问题 + `Ctrl+V` 贴图、默认 Fresh Context 开新会话（喂入方案 + 当前分支真实 diff，防长会话腐化）及当轮切换自测模式（如 `unit_only`）；已交付且原仓库槽位已释放时，通过 `RepoPoolManager.checkout_existing_branch` 自动锁定空闲干净槽位并检出原特性分支（检出失败自动回滚锁），改完依次重跑 `5.构建单测 → 6.自测 → 7.审查 → 8.MR草稿` 停在闸门 B（绝不自动 push）。
  - 钉钉控制群同步支持 `#单号 改代码 [unit_only/auto_local/manual_local/仅单测] <问题清单>`（支持附截图）。
- **只读阶段免独占锁、自动识别目标项目与一单绑定多仓库协同交付（`mt_pipeline/multi_repo.py`）**：
  - **只读阶段免锁防阻塞**：`1.接单（INTAKE） → 2.需求解读（CLARIFY） → 3.方案（ANALYZE）` 全程不抢占 `repo_slots` 独占锁，改为按项目自动挑选最佳本地只读参考仓并将全项目只读参考目录清单注入提示词；即使目标项目全部槽位被编码任务锁满或存在未提交改动，新单依然 0 阻塞完成接单与方案输出。
  - **分析自动选项目 & 闸门 A 多仓库勾选**：禅道待办池移除强制手选单项目的下拉框（改为「🤖 分析自动识别」）；`1.接单` 先按禅道标题+正文初判，`3.方案` 由 AI 核实各仓代码后输出 `TARGET_PROJECTS` 自动回填 `target_projects`，闸门 A 面板提供全部配置项目的多选复选框供一键增删确认。
  - **过闸门 A 原子锁多仓 & 合并 1 条禅道备注交付**：进入 `4.编码（IMPLEMENT）` 时通过 `acquire_slots_atomic` 一次性锁定 1~N 个不同项目的干净槽位并切同名分支（任一仓失败自动回滚新锁防半锁）；`5.构建单测` 逐仓执行各自项目门禁并聚合报告，`6.自测` 离开时按全部绑定仓停受管服务，`7.审查` 汇总多仓 diff，`8~9.交付` 按仓分组勾选文件、逐仓调用 `mr-create.sh` 建 MR 后通过 `zentao-note.py` **合并只写 1 条汇总禅道备注**（汇总全部仓库 commit 号与 dev/master MR 链接）。
- **全项目详细时间点统一（`YYYY-MM-DD HH:MM:SS`）与阶段报告更新时间确定性注入**：
  - 方案对话回灌与本轮用户回复显式附带精确到秒时间戳，硬约束 `plan.md`「已拍板决策」表时间列精确到 `YYYY-MM-DD HH:MM:SS`；`events.jsonl` 轨迹、引擎日志与定时任务 AI 日志补齐日期，钉钉状态最近事件、顶部套餐额度刷新与 PDA 看屏/证据图时间取消日期截断；`docs/` 下全部 11 份阶段报告落盘时幂等注入/刷新顶部 `> 更新时间：YYYY-MM-DD HH:MM:SS`（严格隔离 `mr-desc.md` / `mr-commit.txt` / `zentao-note.txt`）。
- **测试完成后自动提 ODC SQL 工单与 GitLab Master MR 转正指派闭环（第 10 阶段 `10.上线 / release` + `master_release` + `odc_client` + `sql_risk`）**：
  - **独立第 10 阶段 `10.上线`（`stage="release"`）与 `DELIVERED` 状态细分徽章**：将原 9 阶段步骤条升级为 10 阶段，把生产上线操作从 `9.交付` 的 MR 评审卡片拆出为独立节点 `10.上线`（同步落盘 `docs/master-release.md`、写入 `step_runs(stage="release")` 轨迹并提供 `/api/tasks/{id}/docs/master_release` 阅读页，全景流转图升级为 10 阶段）；在保持底层 `DELIVERED` 状态兼容的前提下，任务列表、详情头与钉钉状态按上线进度自动细分显示为 `已交付·待测` → `已提Master` → `已上线`（及 `已交付·待修N条评论` / `上线待介入`）。
  - **0 AI 额度监听提交通知群与「🚀 Master 上线」独立顶部页签**：新增 `MasterReleasePoller`（30s 增量轮询「订单组代码提交通知群」，首次启动锚定当前时间不回放历史），精准捕捉测试 `@本人` 的「提/合/上 master」通知（兼容正文或引用消息提取禅道号、否定语气拦截、引用未回填延迟 1 轮）；在顶部导航栏「📋 任务工作台」紧右侧新增「🚀 Master 上线」页签（`web/static/release.js`），提供通知群轮询与 ODC 一键连通自检、任意禅道号（含未在流水台录单的外部手工 `/mr` 任务）预检与时间策略覆盖（自动/强制立即/强制 22:00）、已交付候选池与历史执行台账，并支持一键定位到任务工作台 `10.上线` 节点及禅道 / GitLab MR / ODC 工单直达跳转。
  - **Master MR 冲突三级自愈**：检测到 Master MR 与最新 `master` 冲突时，借用空闲干净仓库槽位（校验落后提交数 < 190 避开 GitLab 200 commit hook）先尝试 `git merge -X ignore-space-at-eol origin/master`；若存在 `<= 5` 个文件的轻量位置冲突，调用受限预算 AI 引擎消解并强制通过「无残留冲突标记 + 零越界改非冲突文件 + 全局构建锁编译单测门禁」校验后推送；处理不了则立即无损回滚本地仓库并在控制群告警介入。
  - **生产 SQL 防污染提取、生产已执行真实回读核验、表行数风险分级与 ODC 4.4.x 自动提单**：优先提取禅道最新交付备注 `【相关SQL】` 并交叉核对 `sql/pending/`（硬剔除 `test/`、`testdata*`、`query*`、只读查询与 `-- 回退` 注释，区分亿品 `ep` / 梦旋 `mx`）；提单前先通过 `ep-mysql-search` 只读回读亿品/梦旋生产库真实表结构与记录（`CREATE/DROP TABLE`、`ALTER` 列/索引、`INSERT ... NOT EXISTS / VALUES`、`UPDATE/DELETE` 差异行）并结合 ODC 线上历史/在途工单做双重核验——已在生产执行生效的 SQL 自动标为 `ALREADY_EXECUTED` 跳过提单（若单边已执行则只对未执行环境补提，若多列 DDL 半截生效则阻断盲提告警）；仅对尚未执行的 SQL 按语法 + `information_schema.TABLES.TABLE_ROWS` 自动分流：`CREATE TABLE`、白名单配置/字典/角色表 `INSERT`、以及生产表行数 `< 10 万` 的安全加列选 **立即执行 (`AUTO`)**，大表 `ALTER`/索引变更/存量业务表 `UPDATE`·`DELETE` 选 **晚上 22:00 定时 (`TIMER`)**；先确保 SQL 工单就绪再将 Master MR 去 Draft 指派组长 `wupy` 并回读校验，结果及非 SQL 人工待办仅汇总推送到个人研发控制群。
- **并行测试数据准备（`PREP_TEST_DATA`）与正常流程/外部 API 双红线门禁**：
  - 闸门 A 批准方案进入 `4. IMPLEMENT` 切好分支后，立即并行拉起后台造数协线程（`mt_pipeline/selftest_data_prep.py`，`unit_only` 模式自动跳过）：阶段 A 趁编码期间按已批准 `plan.md` 走公共测试环境正常页面/网关业务流程提前造出新单据并写入 `docs/selftest-data.md`（工作目录隔离、业务仓只读、不起本机 Java 服务防撞全局 `BUILD`/`RUN` 锁）；编码结束后 0 AI 额度检查 `implement-report.md` 末尾 `TEST_DATA_DELTA` 标记，仅在编码期改动了所需数据类型时趁 `5. BUILD_TEST` 编译窗口通过 `--resume` 增量补造（阶段 B），进 `6. SELFTEST`（含 `auto_local` 与 `manual_local`）前限时汇合注入现成单号（超时/异常软降级不阻断主流水线）。
  - **两条硬红线门禁**：① 严禁写库 DML/DDL 裸造数，数据库仅限只读查库核验，新数据只能走正常业务流程创建；② 默认硬禁调用或间接触发任何外部三方 API（`allow_external_api=false`），闸门 A（Web 审批栏与钉钉 `允许外部API=<白名单>`）新增显式白名单授权开关（勾选后白名单必填，未授权环节一律停在前置状态）；新增 `/api/tasks/{id}/docs/selftest_data` 阅读页与钉钉 `看测试数据` 指令。
- **「🧠 记忆库」可配置页签（内嵌本地 `mem web` 看板）**：新增 `memory_web.enabled` 配置开关（默认 `true`，设 `false` 时隐藏顶部页签且不挂载 `/api/memory/*` 路由）；点开页签时按需拉起本机 `mem web` 并同源反代内嵌完整看板（概览、混合检索、关键词、条目归档、待审核 staging 合入，全程 0 AI 额度），顶栏同步只读展示 Claude / AGY / Codex 记忆开关与本地 Hook 状态。
- **「⏰ 定时任务」页签（当前用户 crontab 工作台）**：列出每条任务的用途（上方注释）、调度大白话 + 下次运行、命令、日志文件与最近运行（mtime + 日志尾），识别注释掉的任务为「已暂停」；支持暂停/恢复、编辑、新增、删除（均先看 diff，确认后才写；写入前备份到 `data/crontab-backups/`，`base_hash` 防覆盖）、看日志、立即执行（二次确认 + 副作用提醒，独立会话运行）。新增依赖 `croniter`。
- **定时任务单条 AI 助手**（每行「🤖 AI」按钮，「+ 新增任务」同样走弹框）：描述需求 → AI 只读分析给执行计划（`cron_admin.ai`，默认 claude / sonnet / low）→ 计划与可改文件清单可编辑 → 确认后 AI 执行改动并做无副作用自测（`cron_admin.ai_exec`，默认 claude / sonnet / medium；只改 crontab 工作副本 + 确认的脚本，不新建文件、不真跑脚本）→ 展示报告、crontab 与脚本 diff、计划外变动提示，可一键回滚；执行前自动备份到 `data/cron-ai-runs/`。除 HOME 外可改的目录用 `cron_admin.ai_allowed_roots` 配置。
- **自测检查点打卡进度**：自测 Agent 按方案拆检查点并逐点打卡（`mt_pipeline/selftest_progress.py`，写 `docs/selftest-progress.json`）；看板显示分组进度清单（超时标黄、失败/排查中标红、手动刷新）；检查点失败/转排查、超过 `pipeline.selftest_stall_alert_min`（默认 5）分钟未打卡时控制群告警。
- **引擎弹窗模型下拉 + 思考强度**：`GET /api/engines/models` 从 `agy models` / `codex debug models` 实时拉取（claude 内置别名，缓存 10 分钟），模型名可下拉可手填；新增按阶段 `effort`（claude/agy `--effort`，codex `-c model_reasoning_effort`）。
- **每轮完整提示词可查看**：AI 执行时提示词落盘 `data/logs/task-*-*-*.prompt.md`，执行记录与模块栏新增「提示词」按钮（`GET /api/tasks/{id}/runs/{run_id}/prompt`）；`MR_FIX_STARTED` 事件附带用户补充说明。
- **MR 核实分流标签点击筛选**：「建议改 / 建议不改 / 需问产品」点击只看该类，隐藏项勾选状态保留。
- 新增 `AGENTS.md`（`CLAUDE.md` 引用）。

### Changed
- **修复多仓任务只监听主仓 MR 的问题**。交付页按仓库展示 MR 和评论数量，核实、回复及标记解决都保留仓库归属。仅交付部分仓库时，自动回复只处理对应仓库，并引用各自的提交号。仍在监听的旧任务会在下次轮询时补查遗漏仓库，保留已处理记录和修复轮次。
- **修复 `parse_mr_triage_markdown` 跨轮按 `index` 错位套用旧 `mr-triage.md` 核实结论的 bug**：
  - JSON 块中条目显式带有 `note_id` 时严格按 `note_id` 精确匹配，不再把旧轮次 `note_id` 回退按 `index` 误贴到新一轮评审评论上；若整份 JSON 块或旧 Markdown 报告提及的 `note_id` 与当前待处理评论无交集，直接返回空结果，防止打开详情自动 `sync_triage_from_md` 污染新评论（回归 `#18980` `!44645 -> !44667` 错位问题）。
- **修复交付时 `.git/index.lock` 自撞锁、CRLF 文件被 `git diff --cached --check` 误拦及预检退回遗留 `RUNNING`**：
  - `repo_pool.py`（`inspect_repo` / `list_changed_relative_paths`）与 `mr_deliver.py`（`has_staged_or_unpushed_changes`）的只读 `git status` / `diff --cached` 统一补加 `--no-optional-locks`，彻底避免刷新状态与 `git add` 争用 `.git/index.lock`；`stage_selected_files` 遇外部瞬时 `index.lock` 自动退避重试（最多 4 次）。
  - `mr_deliver.py` 自动识别仓库 `HEAD` 本就为 CRLF 的文件（如 `#19053` 的 `matchchannel.jsp`），预检与调用 `mr-create.sh` 时注入 `core.whitespace=cr-at-eol`，保留原文件换行风格且仍严格拦截真实行尾空格与冲突标记。
  - `runner.py` 走 `DELIVER_PRECOMMIT_BLOCKED` 退回闸门 B 时补调 `finish_step_run(status="FAILED")`，不再留下卡在 `RUNNING` 的交付记录。
- **修复独立审查报告 `parse_review_verdict` 对反引号标签与否定句的误判**：
  - 剥离 `[P0/P1/P2]` 标签后紧跟的反引号 `` ` ``（如 ``- **`[P0 阻断]`**：无``、``- **`[P2 建议]`**：``），避免把“无”误计为阻断问题或漏读缩进子条目；
  - 排除「无越界改动（无 `[越界-阻断]` ...）」及 `[越界-阻断]：无` 等否定表述，同时保留反引号包裹的真实越界表格行拦截（回归 `#19053` 实测误报）。
- **减少重复编码与自测**。方案补查撤销、并发、历史数据和状态影响。编码有明确缺项时最多自动补齐两轮，无法确认完成时暂停。
- **返工后按影响范围复测**。有通过记录的展示类小改复测相关场景和主流程，业务逻辑变更完整回归。续测会重新尝试因预算、环境和数据不足跳过的项目。
- **自测与审查结果更明确**。方案审批可确认测试库表结构。自动自测先核对待变更结构，无业务项通过时停止。交付检查标出部分失败、跳过和过期证据。独立审查结论缺失或冲突时交给人工判断。
- **引擎模型标识统一稳定 ID、启动前自动对齐/快速失败阻断与长 `stderr` 根因提取**：
  - `review` 默认模型从易随 CLI 改版的显示名 `"Gemini 4 Neon (High)"` 改为稳定模型 ID `"gemini-4-neon-high"`（同步 `config.py`、`config.example.yaml` 与钉钉示例）。
  - `PipelineRunner._execute_ai_step` 接入 `EngineModelCatalog` 启动前校验：`agy` / `codex` 配置了显示名或历史同代显示名（如 `"Gemini 4 Neon (High)"` / `"Gemini Neon (High)"`）时自动归一化为稳定模型 ID；若模型确实不在当前 CLI 可用列表中（含强刷一次缓存确认），立即快速失败阻断并报出不可用模型名与当前可用稳定 ID 列表，绝不静默切换模型。
  - 修复 `engines.py` 非 0 退出码仅截取 `stderr_lines[-5:]` 导致首行真报错被末尾 `Available models:` 列表淹没的问题，改为优先提取首部关键错误行 + 首尾上下文；「预算与引擎」弹窗同步对 CLI 未识别模型给出红色预警提示。
- **跨单改同文件冲突预警排除已上线任务并改为详情实时计算**：`detect_cross_task_file_conflicts` 复用 `derive_task_release_status` 剔除 Master MR 已 `merged`（已上线）的任务（即使本地槽位尚未释放也不再误报），对仍在途的已交付任务（如 `已交付·待测`、`已提Master`）保留合并顺序提醒并展示细分状态标签；`GET /api/tasks/{id}` 改为实时查库计算冲突，避免其他单上线/取消后残留旧缓存快照。
- **交付与审查闭环五大体验优化**：
  - **MR 全部完结自动切回基线并释放仓库槽位**：`MrReviewPoller` 检测到追踪的 `dev` / `master` MR 全部合并或关闭时，自动校验本地工作区干净度（`inspect_repo` 无未提交改动）后将仓库切回 `base_branch`（`master`）、释放 `repo_slots` 锁并解绑已完成任务的 `repo_slot`（若检测到未提交文件则拒绝自动释放并提醒保护现场）；同时在轮询启动与周期巡检时自动回收存量已完结任务的干净槽位。
  - **离开自测自动释放全局 `RUN` 租约 & 构建锁自动排队**：无论自测完成、超时还是人工中止，离开 `6. SELFTEST` 时一律自动停止归属当前仓库槽位的受管本地服务（严格校验 `TRADE_ROOT == repo_path`，不触碰其他槽位服务）；`5. BUILD_TEST` 遇到其他任务占用 `RUN` 租约（`EXIT=3`）时不再直接判失败，改为 0 AI 额度自动轮询排队（`pipeline.build_lock_wait_timeout_min` 默认 45 分钟、每 20s 探测，可随时点停止中止），锁释放后自动开编且不消耗自动修复轮次。
  - **审查回炉与 MR 评审修复支持当轮切换自测模式**：「按审查意见修复」与「合并修复选中评论」操作区新增本轮自测模式下拉框（小改注释/单测可一键切 `unit_only` 跳过重跑全量 UI 自测）。
  - **MR 评审 `escalate_after_min` 超时熔断仅限全自动模式**：默认半自动模式（`mr_watch.auto_fix=false`）不再按墙钟 60 分钟误报熔断（保留最大轮次与总预算双重熔断），仅全自动无人值守返工模式启用超时升级。
- **自动自测改为「按打卡续期」+ 断点续测不清空进度**：
  - 续聊重跑 `selftest` 时保留 `docs/selftest-progress.json` 中已 `pass`/`skip` 的检查点与截图证据，仅将未完成项置为 `todo`，切换断点续测提示词并续接原会话（同时开启 CLI `resuming` 保护，防止 AI 误调 `init` 把已有进度清空；传 `--force` 或代码重编后才重置）。
  - 自测阶段不再按固定 `1800s` 总时长硬杀：连续 `pipeline.selftest_idle_timeout_min`（默认 15）分钟无新打卡/报告进展才判定卡住终止；总耗时每满 `pipeline.selftest_long_run_alert_min`（默认 60）分钟在控制群提醒一次但不中断。
- **闸门 B 推送后自动回复并 Resolve MR 评审评论**：
  - 保存产品确认口径后，前端自动将「需问产品」条目纳入默认勾选，避免合并修复时漏勾；`trigger_batch_fix` 默认自动跳过已核实为「建议不改」的误报项。
  - `draft_mr` 阶段在存在本轮修复评论时顺带按实际已修改代码生成 `mr_comment_replies`，淘汰问产品前的“正在和产品确认”旧草稿。
  - 闸门 B 新增默认勾选的「推送成功后自动回复并标记 Resolved 本轮 MR 评审评论」（可展开微调每条文案），批准交付推送成功后一步完成 GitLab 回复与 Resolve；超时熔断排除 `wontfix` 项，待修复项归零时自动清除熔断红条。
- **顶部套餐额度拆分为 3 个独立标签**：将 Antigravity (AGY) 下的 `Gemini` 与 `Claude / GPT` 两个模型池拆成独立额度 pill（`Claude`、`AGY · Gemini`、`AGY · Claude / GPT`），各自独立计算绿/黄/红预警色与悬停详情，避免其中一个池耗尽把整个 AGY 标红。
- **顶部页签各管各的内容**：AI 套餐额度改为标题栏下一行的常驻单行概览（不再折叠，悬停 pill 看各窗口剩余与重置时间），所有页签可见；KPI 卡片、仓库池总览和顶部任务按钮（禅道待办 / 仓库池详情 / 刷新 / 手工录单）只在「任务工作台」显示。
- **造数与 PDA 真机剧本技能联动**：`PREP_TEST_DATA` 与 `SELFTEST` 阶段提示词接入个人技能 `ep-test-data`（优先复用正常业务流程造数配方脚本，Playwright 运行目录统一收口至 `ep-test-data/.runtime/playwright/` 避免污染业务代码仓）以及 `test-app-with-adb` 的 `dt50-pda flow-run` 参数化 JSON 剧本回放。
- **禅道原文（`docs/zentao.md`）图片内联预览与页内大图弹窗**：`1. INTAKE` 接单及查看存量单 `zentao.md` 时，自动将 `zentao-ops` 已下载的本地截图归档至任务 `evidence/.chat/zentao-*`（与自测证据物理隔离，不污染 Proof of Work）并转换为可内联渲染的 Markdown 图片（保留本地路径供 AI `Read` 读图）；控制台 `.md-body img` 与独立文档阅读页均支持点击遮罩大图预览（`Esc` 关闭 / 新标签页看原图）。
- **任务工作台 UI 精简与双栏独立滚动**：
  - 顶部区压缩：移除顶栏重复的「仓库池详情」按钮，将运行中/待审批/已交付 KPI 合并为仓库池折叠条左侧可点击筛选胶囊，首屏工作区大幅上移。
  - 双栏定高独立滚动：`#workbenchGrid` 自适应视口剩余高度，左侧任务队列常驻可见，右侧详情区内部独立滚动且 9 阶段步骤条吸顶常驻（已完成阶段带 `✓` 标记）。
  - 详情头与信息收敛：详情头仅保留标题、状态、刷新图标与「⋯ 更多」菜单（收纳引擎/预算、指定阶段重跑、释放仓库锁、取消任务）；元信息与终端接管命令合并为单行（支持一键复制分支、接管命令与产物目录）。
  - MR 评审「问产品」面板按需折叠：无待问产品项、无待确认私聊回复且未处于等待产品回复状态时默认折叠为单行摘要，同时移除 `mr-triage.md` 报告的内嵌套娃滚动条。
- 定时任务列表按状态排序：生效在前、已暂停沉底（同状态保持 crontab 原顺序）。

### Fixed
- **修复定时任务开启后群通知一直显示「发送结果待核实」的问题**。合并和开启通知被明确拒绝时保留错误码并在下轮重试。结果不明时先核对「个人工作消息处理」的群记录，匹配后显示消息时间。新通知满 5 分钟、群记录完整且确认缺失时，最多补发一次。刷新页面不会触发补发。
- **修复 Claude 调用 CodeGraph 时因未获授权导致流水线中断的问题**。只读和写入阶段默认按服务名授权 CodeGraph，已设置的自定义工具白名单保持不变。
- **MR 评审评论拉取改为采集全部未解决评论（不再误过滤本人账号发起的审查意见）并同步清理 GitLab 已解决项**：移除 `fetch_mr_review_comments()` 中 `uname == self_username` 的过滤，只要是开启审查且未解决的可解决评论（`resolvable=True` 且 `resolved=False`）无论发起账号是谁一律采集（支持多页自动翻页）；同时流水台自身发出的回复自动将 `reply_note_id` 记入 `seen_note_ids` 防自环，轮询时同步剔除已在 GitLab 网页端被手动标记 `Resolved` 的待处理评论。
- **方案续聊发送带截图消息时出现重复双气泡及暴露内部 `Read` 路径指令修复**：前端乐观占位消息原先用 `m.content === pendingUserMessage.content` 精确全等判定落库，因后端 `_merge_text_and_images` 会追加 `### 附带图片...` 与本地绝对路径导致比对失配，AI 运行期间同时渲染已落库气泡与「你 · 刚刚发送」占位气泡；现改为记录发送前消息 `id`/数量水位并兼容图片名与清洗后文本比对，落库即刻消除乐观占位；同时用户聊天气泡展示时隐藏面向 AI 的 `Read 工具` 提示行与超长本地文件路径（底层喂给 AI 的 `messages.content` 保持不变），并移除遗留的重复 `.md-body img` 新开标签页监听器（统一走页内 Lightbox 大图预览）。
- **引擎与预算弹窗、闸门 A 及重跑弹窗的「引擎-模型-思考强度」联动与「已定制」误标修复**：跨引擎切换时自动清空旧引擎模型与思考强度（不再将 AGY 模型残留或继承给 Claude/Codex），并在弹框内按 `(阶段, 引擎)` 暂存草稿支持来回切换不丢配置；模型输入框升级为带独立「▼」全量候选浮层的可手填组合框（消除原生 `datalist` 在输入框非空时点下拉箭头被当前文本过滤只剩 0～1 项的问题）；选择 AGY 自带强度后缀模型时自动将思考强度置回「默认」防参数冲突，选择 Codex 模型时按该模型实际支持的 `efforts` 过滤并展示 `default_effort`；修复将思考强度切回「默认」后被异步拉取覆盖弹回旧值的问题；修复保存一次后全部 6 个阶段永久显示 `已定制` 及固化默认配置的问题（后端对比 `base_cfg` 判定 `overridden` 并自动消解与全局默认一致的覆盖项，钉钉 `切引擎` 同步清理旧 `effort`）。
- **MR 评审监听忽略未开启审查的普通评论（`individual_note` / `resolvable=false`）并自动清理已合并 MR 残留评论**：`fetch_mr_review_comments()` 现严格只采集开启审查的可解决讨论/行内评审意见（`individual_note=False` 且 `resolvable=True` 且 `resolved=False`），不再把审核人或 AI 审查机器人发出的“建议合并 / 未发现缺陷”等普通非审查评论误判为待修复项；同时在轮询与详情读取时自动剔除历史已缓存的 `resolvable=False` 普通评论及已合并/关闭 MR 上的完结评论。
- **独立审查（`7. REVIEW`）已确认口径 `[偏离]` 误阻断死循环与 `.jsp` 越界误报**：`parse_review_verdict()` 豁免注明“已确认/可接受/不阻断/口径变更”的受控 `[偏离]`，并在首行明确为 `PASS` / `PASS_WITH_NOTES` 且无硬性 `[缺失]`、`P0`、越界阻断时尊重审查结论直接放行；`build_review_prompt()` 自动注入 MR 评审返工评论与 `product_answers` 产品最新确认口径；`extract_mentioned_files()` 补齐 `jsp/html/css/sh` 等后缀并支持展开 `foo.jsp/js` 斜杠简写。
- **进闸门 B 前未暂存行尾空白漏检与 `9. DELIVER` 失败不可重跑死胡同**：`8. DRAFT_MR` 与 `9. DELIVER` 前新增 `check_worktree_whitespace()` 自动清理本次新增行上的行尾空格与文件尾多余空行（不动历史行，若有残余冲突/空白错误直接在闸门 B 交付证明标红）；交付在产生新 commit 前被预检拦截或触发 `retry_stage("deliver")` 时，自动安全退回闸门 B（`WAIT_MR_APPROVAL`）而非卡死在 `FAILED(deliver)`。
- **AI 子进程继承 `mt/.venv` 导致外部 Skill 查库报缺 `PyMySQL`**：`run.sh` 改为 `uv sync --frozen -q` 后直接 `exec .venv/bin/uvicorn`（保持原生系统环境变量并消除 `uv run` 双层父进程包装），同时 `engines.py` 与 `cron_ai.py` 增加 `_clean_engine_env()` 兜底剥离外层 `VIRTUAL_ENV` 与 `$VIRTUAL_ENV/bin`，并在 `DEFAULT_CLAUDE_READONLY_TOOLS` 补齐 `Bash(python *)`，使 Claude / AGY 子进程调用 `ep-mysql-search` 等公共 Skill 时直接命中宿主机 Python 环境。
- **闸门 B 交付暂存兼容 `git rm` 已暂存删除文件**：`stage_selected_files()` 逐文件暂存时识别已被 AI 通过 `git rm` 同时从工作区与 index 删除（`HEAD` 中存在）的路径，跳过向 `git add --` 重复传递，修复首次点批准交付报 `fatal: pathspec '...' did not match any files` 的问题，同时保留不存在路径的真实报错能力。
- **闸门 B「同步写入禅道备注」误判已写过**：原来只要 `deliver_result` 落盘（交付失败也会写）或 MR 有修复轮次就默认不勾，导致首次交付被 `git diff --check` 拦截后重新批准时漏写禅道备注；改为仅当存在「带 `--zentao` 的正式交付执行成功」记录时才默认不勾（详情接口新增 `zentao_note_delivered`）。

## [0.4.0] - 2026-12-15

### Added
- **需求解读阶段（`2. CLARIFY`：大白话 + 业务流程图重写产品需求）**：
  - 流水线升级为 **9 阶段**（在 `1.接单` 与 `3.方案` 之间新增 `2.需求解读`）：基于工单图文与历史备注（允许轻量只读查代码枚举/文案翻译术语），用几句通俗大白话 + Mermaid `flowchart` 业务流程图输出 `docs/requirement.md`，完成后自动衔接方案分析不增加停顿卡点，并将需求解读注入方案分析与审查上下文。
  - 新增 `POST /api/tasks/{id}/clarify`、`PUT /api/tasks/{id}/requirement`、`/api/tasks/{id}/docs/requirement` 阅读页与钉钉 `看需求` 指令；支持历史存量任务一键只读补跑需求解读（不回退当前阶段状态）以及贴图纠偏重绘、源码微调。
  - 本地集成 `mermaid.min.js`（带 SVG 内存缓存防 SSE 刷新闪烁），在控制台与极简文档阅读页直接渲染矢量流程图。
- **节点直达式工作区布局 & 项目级「任务流程流转图」页签**：
  - 移除底部割裂的混合 Tab 栏：任务公共信息（元数据、带阶段标记的终端接管命令、实时轨迹、告警横幅）固定于顶部，下方 `1.接单 ～ 9.交付` 9 个流程节点直接点击切换对应节点的专属产出与操作（每个节点严守单一职责，不堆叠跨阶段前置卡片）。
  - 顶部主导航新增 **`📋 任务工作台` | `🗺️ 任务流程流转图`** 双页签（任务节点栏右侧同步提供 `🗺️ 流转图` 快捷页签）：实时染色展示 9 阶段 + 双人工闸门 + 4 大自动闭环，叠加任务各阶段真实执行次数/耗时/费用与流转足迹时间轴，支持 `TD/LR` 切换、缩放及点击图中阶段框直接跳转。
- **待确认问题逐条交互分流（你直接拍板 vs 留给产品）**：
  - 「📋 业务 / 需求待确认」每条支持 `👥 问产品` / `✓ 我定(按推荐)` / `✎ 我自己定` 三档切换：点选我定后自动提取推荐口径汇总一键填入/发送续聊框，**同时实时从下方钉钉问产品草稿中剔除并重排剩余序号**，无需等 AI 先跑完一轮即可并行推进；全部由本人拍板时自动收起钉钉发送区。
  - 「🔧 技术 / 研发待确认」同步支持单条或全量一键 `✓ 按推荐` / `✎ 自定义`。
- **GitLab MR 评审意见结构化分流、一键回复 Resolve 与问产品闭环**：
  - AI 只读核实（`mr-triage.md`）输出结构化 `mr-triage-json`，自动将每条评论分流为 `fix`（建议改）、`wontfix`（不改，附礼貌回复草稿）、`ask_product` / `partial_ask`（需问产品，附大白话问题）。
  - 支持在控制台勾选或单条直接在 GitLab MR 讨论串下回复并标记 `Resolved`、一键整理需问产品条目复用专项群/私聊发送钉钉并回读吸收产品确认口径，口径齐备后一次性合并修复待改项。
- **自测改动页强制截图 + `#16a34a` 绿框与 `✓ 本次改动` 左上角标高亮**：
  - 升级 `build_selftest_prompt`：凡涉及 Web 页面或 PDA 界面改动强制进入实际改动页验证截图，内置零裁切 `position:fixed` `#16a34a` 绿框 + 左上角绿底白字 `✓ 本次改动` 角标注入脚本（Playwright + `pshot` 与 PDA ADB + Pillow 双端模板）。

### Fixed
- **构建锁冲突（`EXIT=3`）零额度保护与带报错回编码修复**：
  - `gates.py` 新增 `parse_build_queue_resource_block()` 精准识别 `build-queue.sh` 因全局 `RUN` 服务租约互斥返回的 `EXIT=3`（`task-resource: blocked`），`_stage_build_test_with_autofix` 遇到锁冲突立即 0 额度快速失败并报出占用任务与服务名，**绝不误扣 2 轮 AI 自动修复配额**；多模块 Maven 输出额外前置摘录被 Reactor Summary 顶上去的 `[ERROR]` 关键行。
  - 当 `build_test` 真实编译/单测失败中断后，重跑 `implement`（含一键按钮 **`🔧 带此报错回 4.编码 修复`** / **`换引擎回 4.编码 修`**）即使不手填提示词也自动携带 `docs/build-test-report.md` 最新报错尾段（同引擎续聊或跨引擎 Fresh Context 定点修，不重置分支）。
- **聊天贴图与自测证据图物理隔离**：
  - 聊天与钉钉讨论上传图片改存至隐藏目录 `evidence/.chat/`（附件读取接口兼容回退旧路径，历史聊天气泡不断链）；`/evidence` 画廊与交付证明（Proof of Work）统一排除 `.chat/` 及历史 `chat-*` / `dingtalk-*` 贴图，仅保留真实自测截图与 `manual_local` 确认通过截图。
- **跨引擎会话校验与缺失会话自动回退**：
  - `_resolve_reusable_session_id()` 按历史 `step_runs` 校验 `session_id` 归属引擎，跨引擎切换或遇到 `conversation/session not found` 时自动清理旧会话 ID 并无缝降级全新会话执行；定向修复（如 MR 评论修复）若遇瞬时网络 EOF 中断，重跑 `implement` 自动恢复原修复提示词。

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
