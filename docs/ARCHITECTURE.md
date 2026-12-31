# mt-pipeline 系统架构与运行模型

本文档说明 `mt-pipeline` 当前的整体架构、状态机流转、进程/线程执行模型、持久化布局与核心安全护栏，便于快速理解系统运行方式与后续演进方向。

---

## 1. 总体系统架构

```mermaid
flowchart TB
  subgraph UI["交互入口层（双端等效控制）"]
    WEB["Web 控制台 (web/index.html + workbench.js + app.js + cron.js + memory.js)\n任务工作台 · 流转图 · 定时任务 · 记忆库 页签\nSSE 实时轨迹 · 双闸门审批 · 贴图回复"]
    READER["极简全文阅读页\nGET /api/tasks/{id}/docs/{kind}"]
    DT_GRP["钉钉专属控制群\n左侧自定义机器人 Webhook 回复\n右侧用户指令/引用/贴图"]
  end

  subgraph CTRL["控制面（单进程 FastAPI / uvicorn :18900）"]
    API["REST API + SSE 推流\nmt_pipeline/app.py"]
    BUS["内存事件总线 TaskEventBus\n实时广播 progress / state"]
    DB[("SQLite 数据库\ndata/mt_pipeline.db\n7 张核心表（含 global_settings）")]
    POLLERS["0 AI 额度后台常驻轮询线程\n• DingTalkControlPoller (15s)\n• MasterReleasePoller (30s)\n• ProductQAPoller (5m)\n• MrWatchPoller (5m)"]
    QUOTA["AI 套餐额度缓存\nQuotaService (只读)"]
    CRON["定时任务工作台\ncron_admin.py + cron_ai.py\n备份 · diff 确认 · AI 分析/执行/回滚"]
  end

  subgraph EXEC["编排与执行层（进程内后台线程 + 无头子进程）"]
    RUNNER["PipelineRunner\n每任务 1 个 daemon 线程 mt-task-{id}"]
    ENG["多引擎无头执行器 engines.py\nsubprocess.Popen(stdout=PIPE)\nclaude / agy / codex / mock"]
    GATES["确定性门禁 gates.py\nbuild-queue 构建锁 · PoW · 范围漂移 · 冲突预警"]
    POOL["独立仓库池 RepoPoolManager\n多槽位锁 · 脏仓保护 · 分支准备"]
    WS["任务产物工作区 TaskWorkspace\ndocs/ · sql/pending/ · evidence/"]
  end

  subgraph EXT["外部工具与平台"]
    ZT["禅道 API\n拉单 / 待办池 / 写备注"]
    GL["GitLab / mr-create.sh\n干跑预检 / 提 MR / 拉评审评论"]
    DWS["钉钉 dws-wrapper + Webhook\n群消息拉取 / 截图下载 / 产品群沟通"]
    CLIS["本地 AI CLI\nclaude · agy · codex"]
    CRONTAB["当前用户 crontab\ncrontab -l / crontab <file>"]
  end

  WEB <-->|HTTP / SSE| API
  READER -->|HTTP| API
  DT_GRP <-->|Webhook 发 / dws 拉| POLLERS
  POLLERS --> RUNNER
  API --> DB
  API --> RUNNER
  API --> QUOTA
  API --> CRON
  CRON --> CRONTAB
  CRON --> CLIS
  API --> BUS
  BUS --> WEB

  RUNNER --> DB
  RUNNER --> POOL
  RUNNER --> WS
  RUNNER --> GATES
  RUNNER --> ENG
  RUNNER -->|状态通知 & 增量回复| DWS

  ENG --> CLIS
  POOL --> GL
  RUNNER --> ZT
  POLLERS --> GL
  POLLERS --> DWS
```

---

## 2. 十一阶段状态机与双人工闸门

自测启动 AI 前先经过 `runner._selftest_turn`。进程内名额保证同一时间只有一个任务自测，等待不设上限。随后查询协调器，被流水台以外的服务或编译占用时按 `build_lock_wait_timeout_min` 排队，超时或人工停止时不启动 AI。print 不启动 Java 服务，不排队。
自测结束后 `gates.stop_task_local_services` 停止本仓库的受管服务。CPS 没有登记租约，按启动命令中的 war 路径确认归属后，调用 `trade-cps-local.sh stop` 停止。等待时限须长于各服务 `TimeoutStopSec` 之和，否则脚本会中途被杀。仍有残留时记录 `SELFTEST_SERVICES_STOP_WARN`。
自测期间有命令被拒时仍按打卡判定结果，被拒命令写入结论，全部通过时降为 `warn`。其他阶段有命令被拒仍会中断。

「更多 → 人工接管」调用 `POST /api/tasks/{task_id}/takeover`。仅允许空闲的排队、等待人工确认和失败任务进入终态 `MANUAL_TAKEOVER`。
Runner 在启动线程的互斥锁内核对主任务和造数线程。`mt_pipeline/manual_takeover.py` 在同一事务内释放该任务持有的全部仓库槽位、更新状态并记录接管事件。
保留原阶段、异常、工作目录和分支，仅供回看。接管不切分支、不停服务、不处理全局构建锁，不触发交付或禅道变更。

系统围绕 **11 个阶段（按测试人显示验收）** 与 **4 个人工决策停靠点**（2 个必经闸门 + 2 个条件暂停点）运行，所有外部写操作（push、建 MR、回写禅道、提生产 ODC 工单与转正 Master MR）严格受门禁或测试通过信号把关。

```mermaid
flowchart LR
  S0(["录单 / 禅道待办池"]) --> S1["1. INTAKE\n拉禅道 · 下载 Seafile 文件 · 锁干净槽位 · 建工作区"]
  S1 --> S1B["2. CLARIFY\n大白话 + Mermaid 流程图\n重写需求 requirement.md"]
  S1B -->|"自动衔接"| S2["3. ANALYZE\n只读扫库写 plan.md\n另外两家复核、作者改稿\n拆分技术/业务问题"]
  S2 --> GA{{"🛑 闸门 A\nWAIT_PLAN_APPROVAL"}}

  GA -->|"你逐条拍板 / 续聊 / 吸收产品钉钉回复"| S2
  GA -->|"批准方案"| SYNC["检查方案和补充要求，有变更时联动解读和流程图"]
  SYNC -->|"无变化、同步成功或保留原文后继续"| S3["4. IMPLEMENT\n切分支 · 编码写单测"]
  GA -.->|"并行协线程阶段 A (正常业务流程预造)"| SP["PREP_TEST_DATA\ndocs/selftest-data.md"]
  S3 -.->|"TEST_DATA_DELTA 非空则阶段 B 增量补造"| SP

  S3 -->|"PARTIAL 最多续做 2 轮"| S3
  S3 -->|"COMPLETE"| S4["5. BUILD_TEST\n按项目配置编译与单测，print 和 app 直跑\n(EXIT=3 锁冲突 0 额度保护)"]
  S4 -->|"真实编译单测失败自动修 ≤2 轮"| S3
  S4 --> S5["6. REVIEW\n独立引擎审 diff + 需求覆盖 + 范围漂移"]
  S4 -.->|"只改了测试代码，沿用上次审查和自测"| S7
  S5 -->|"结论不明 / NEEDS_FIX / 硬性阻断"| GR{{"🔍 审查与自测决策\nWAIT_REVIEW_DECISION"}}
  S5 -->|"PASS / PASS_WITH_NOTES"| S6["7. SELFTEST\nunit_only / auto_local(绿框高亮截图) / manual_local"]
  SP -.->|"限时汇合注入单号 (Soft-fail)"| S6

  S6 -->|"manual_local 模式"| GM{{"🧪 人工自测\nWAIT_MANUAL_SELFTEST"}}
  GM -->|"打回修复 (Fresh Context)"| S3
  GM -->|"确认通过"| S7

  S6 -->|"自测失败 / 关键场景跳过，附已有审查意见"| GR
  S6 -.->|"自测期间代码变了"| S5
  GR -->|"按审查修复 (Fresh Context)"| S3
  GR -->|"忽略审查但还没自测，或补测失败项"| S6
  GR -->|"自测无阻断，人工接受审查意见"| S7

  S6 -->|"通过"| S7["8. DRAFT_MR\n起草 Commit/MR/禅道备注\n执行 mr-create.sh --dry-run"]
  S7 --> GB{{"🛑 闸门 B\nWAIT_MR_APPROVAL\n交付证明 PoW + 逐文件勾选"}}

  GB -->|"批准交付"| S8["9. DELIVER\n执行 mr-create.sh\npush + 建 dev/master MR + 写禅道"]
  S8 -.->|"已部署后手动启动"| SA["10. ACCEPTANCE\n内嵌实时画面 · 截图与报告"]
  S8 -->|"通知或手动触发，本人必测须确认报告并核实禅道备注"| S9["11. RELEASE\n核验生产 SQL 并转正 Master MR\n全部合并后通知并按需提 ODC"]
  SA -.->|"仅本人必测，人工确认报告并回读禅道备注"| S9
  S9 --> DONE(["DELIVERED 已上线"])

  S8 -.->|"MR Watch 0 额度轮询\n只读核实分流 / 问产品 / 一键回复 Resolve / 合并修复"| S3
```

---

### 2.1 完成度与返工

- 初次方案和后续讨论都要用代码证据和反例核查各入口、并发、旧页面、重复提交、撤销重做及上下游影响。复用原有方案阶段。
- 从已批准方案的「自测验证清单」提取「编号、场景、操作与预期」三列表，主流程为 `1.1`。
  编码、自测、审查共享 `extra_context.validation_cases`。自动自测预置检查点，新增风险单列，漏项或替换预期须补测。
  旧任务返工优先沿用实际打卡编号。旧方案无可解析表格时，首次打卡后保留业务检查点。
- 切换引擎或原编码会话失效时，补入完整批准方案、审批要求、当前分支差异、已确认的审查取舍和待修问题。
- 编码和修复报告在 `TEST_DATA_DELTA` 前写单行 `IMPL_STATUS: COMPLETE`、`IMPL_STATUS: PARTIAL | 缺项` 或 `IMPL_STATUS: BLOCKED | 原因`。
  只有列明可继续实现的缺项才沿用分支和会话补齐，每轮仍检查预算。缺少标记、阻塞或两轮后仍未完成会停在编码阶段。
- 首次编码和所有修复轮次都带 `prompts.CODE_COMMENT_RULE`，由 `IMPLEMENT_RESULT_RULE` 统一附加，要求补齐本次新增声明的业务约束注释。
- 权限资源和角色授权不进 `sql/pending`，由方案、编码报告和交付备注列为手工配置（`prompts.MANUAL_CONFIG_RULE`）。两库相同的 SQL 只出一份。
- 造数、自测和续测提示词都带 `prompts.MISSING_TEST_DATA_RULE`：缺数据先走正常业务操作补造，造不出来才标 `blocked`。改测试库状态的 SQL 写到 `sql/testdata/` 交用户决定，上线提取只扫 `sql/pending`。
- 方案审批可以确认测试库已就绪。自动自测发现 `sql/pending` 下的表结构变更时，要求先只读核对并打卡 `0.ddl`。人工自测会收到待核对清单。
- 自动自测按报告和打卡记录写入 `extra_context.selftest_gate`。准备项 `0.x` 不计业务通过。
  环境、权限、预算受阻时标 `blocked`。全部跳过、打卡未完成或缺报告时停在自测阶段，续测保留通过项和明确排除项。
  部分可选场景跳过时标黄并列出编号。业务失败时标红，附上已有审查意见停在 `WAIT_REVIEW_DECISION`，不再重跑审查。
  失败项须复测通过。忽略审查、重跑草稿、切至仅单测或强行交付均不能清除失败记录。
- MR 核实只读生成 `case_changes`，不直接改验收。工作台按编号合并重复意见，同一业务选择只问一次，来源与新旧预期折叠展示。
  AI 明确标为 `coverage`、原场景和预期完全一致、只在末尾追加补测且所选评论一致建议修复时，工作台默认带入，可取消。
  提交修复时 `auto_case_changes` 单独传递，服务端按当轮评论复核。改变规则或突破已排除范围用 `decision`，只接受人工确认。旧报告不自动采用，过期或冲突不预选。
  生效后同步方案、需求解读和 `validation_cases`，在 `CASE_REVISED` 记录来源与新旧值。未勾选的建议不能作为范围变更依据。
  编码报告的 `CASE_CHANGES` 非空时，任务停在 `WAIT_REVIEW_DECISION`，由 `POST /api/tasks/{task_id}/case-decision` 确认或保留原预期，再继续构建。
  已有本地自测失败的任务也可从同一入口修订并补测。先核对原工作树和方案指纹，沿用未变的通过项，修订项记入 `revision_required`，不能跳过。审查按新方案重新核对。
- 基础和增量造数分别写入每次调用独占的临时 Markdown。协调器检查退出状态、清单四个章节、当前任务句柄与方案版本后，才原子替换正式清单并登记版本。失败只记告警，旧清单须先核验，历史报错文件不提供给下游。
- 编译通过后先审查、再自测。`selftest_gate.status=pending` 表示本轮还没自测，此时不能起草或交付，忽略审查会继续到自测。
  `retest.review` 记录审查时的代码标识和是否放行。`runner._advance_checks` 按这两项决定下一步，同一份代码不重复审查，代码变了才重审。
- 返工按本轮实际改动分级，结果记在 `extra_context.retest.scope`：
  - `unchanged`、`docs`：沿用上次的编译、审查和自测。
  - `tests`：只改了 `src/test/`，重跑编译和单测，不审查、不启动服务。删除测试不算这一级。
  - `ui`、`local`、`manual`：编译、审查，再测受影响的场景。上一轮还没自测就再次返工时，合并两轮的场景。
  - `full`：范围不明、改了表结构或测试数据，编译、审查，再测全部场景。
  前三级都要求上次审查已放行、自测已通过，否则照常审查。交付提交的内容与自测过的一致时，更新已验证的代码标识，交付后的返工同样按上面分级。
- 关键场景是主流程 `1.1` 和方案中标了 `[关键]` 的场景。被跳过时记入 `selftest_gate.key_skipped`，自测后停在 `WAIT_REVIEW_DECISION`。
  人工可以回到自测补测，也可以接受未验证。接受后记入 `extra_context.accepted_skips`，不再重复询问，重新批准方案时清空。
- 方案用 `⚠️ 涉及外部 API：说明` 标出待授权调用。批准时既未授权也未确认不授权，接口返回 409，钉钉回复提示，任务不变。
  重跑自测时可以补填授权范围，事件记为 `EXTERNAL_API_AUTHORIZED`。
- 返工开始和结束时比较各绑定仓库的版本及文件内容。仅在上次构建成功、全量自测证据有效且基线匹配时缩小范围。
  无改动或仅普通说明文档、独立 Java 行注释变化可复用验证。无改动且已有通过审查的待批草稿时保留草稿。
  源码修改保留构建门禁。实施报告在 `IMPL_STATUS` 前列 `RETEST_CASES: 2.1,3.1`，页面展示改动另含主流程冒烟。
  库存、事务、并发、公共逻辑、表结构、影响不明或编号无效时完整回归。复测范围与原因记在 `extra_context.retest`。
  提意见改代码时可以人工指定复测编号（`scope=manual`），优先于系统判断，但须包含上次失败的场景。
- 编码自查与独立审查共用 `prompts.py` 的 `REVIEW_CHECKLIST`，要求首轮一次列全问题。P2 是否返工由人工勾选决定。
  审查差异上限为 6 万字符，多仓先满足改动小的仓库。未完整展示的文件会逐个列出，要求审查时用只读工具查看。
- 独立审查报告首行声明结论，末尾 `review-verdict` 代码块写 JSON，含相同的 `verdict` 和问题清单 `issues`。程序只读该代码块，正文供人阅读。
  每条问题含 `level`、`source`、`title`、`file`。P0、需求缺失、越界或历史关联均停在审查决策，与 AI 给的结论无关。
  新报告缺少清单或格式无效时暂停，不扫描正文补猜。没有 `issues` 的旧报告才按正文标签识别。
  结论缺失、冲突、结构损坏或存在硬性阻断时，复用 `WAIT_REVIEW_DECISION` 等待人工处理。
  先复核上轮问题，再审查本轮差异。直接影响本次流程的 `[历史关联]` 需人工决策。无关历史问题和优化建议仅记录。
  人工接受的意见保留在 `extra_context.review_acceptances`，重新提出时必须说明新增证据。

## 3. 进程与线程运行模型（为什么重启 `./run.sh` 会中断运行中的任务？）

> **核心结论**：当前 `mt-pipeline` 采用 **单进程内嵌编排模型**（`uvicorn` 主进程直接持有执行线程与子进程管道），而不是「独立常驻 Worker + Web 控制面解耦」架构。

```mermaid
sequenceDiagram
  autonumber
  participant U as 用户 (网页 / 钉钉群)
  participant UV as uvicorn 主进程 (app.py)
  participant TH as 编排线程 mt-task-{id} (daemon=True)
  participant SUB as AI 子进程 (claude/agy/codex)
  participant DB as SQLite & 磁盘日志

  U->>UV: 触发执行 (如 #10001 修复 / 批准)
  UV->>TH: PipelineRunner._spawn() 启动守护线程
  TH->>DB: 写入 step_runs (status=RUNNING)
  TH->>SUB: subprocess.Popen(cmd, stdout=PIPE, stderr=PIPE)

  loop 实时流式消费
    SUB-->>TH: stream-json 逐行输出 (stdout PIPE)
    TH->>DB: 写 events.jsonl / 更新 session_id & 增量费用
    TH-->>UV: EventBus 推送 SSE 进度
    TH->>TH: 检查工具调用轮次 / 费用硬熔断 / 取消信号
  end

  Note over UV,SUB: ⚠️ 若此时重启 ./run.sh 杀死 uvicorn 主进程：
  Note over TH: 1) daemon 线程立即销毁，_active_tasks 内存表清空
  Note over SUB: 2) stdout/stderr PIPE 断开，AI 子进程中断或失联
  Note over DB: 3) 即使 AI 曾写完半截代码，推进下一阶段 (BUILD_TEST→REVIEW) 与发通知的编排线程已死
  Note over UV: 4) 新 uvicorn 重启后只能看到 DB 里残留 RUNNING，但无句柄可接回，标记「进程已失联」
```

### 3.1 当前单进程模型的构成
1. **主进程（`uvicorn mt_pipeline.app:app`）**：提供 HTTP API、静态控制台、极简阅读页与 SSE 推流。
2. **4 个后台 0 额度轮询守护线程**（随 FastAPI 启动，日常空跑 0 AI 额度）：
   - `mt-dingtalk-control-poller`：每 15 秒轮询钉钉控制群新消息并路由指令；
   - `mt-master-release-poller`：每 30 秒轮询钉钉「订单组代码提交通知群」测试 `@本人` 的提 master 通知，自动完成冲突自愈、生产 SQL 风险分级与 Master MR 去 Draft 指派组长。全部合并后通知并按需提 ODC 工单。单条消息执行报错时下一轮重试一次，再失败写入上线台账；
   - `mt-product-qa-poller`：每 5 分钟轮询产品专项群/私聊回复并自动吸收；
   - `mt-mr-watch-poller` 每 5 分钟按仓库轮询评审意见。交付后按 `bound_repos` 中各自的分支登记 MR，旧任务在轮询时补查缺失仓库。`mr_watch.checked_slots` 记录查询成功的仓库槽位，避免将查询失败当作没有 MR。
     MR 以 `project_path + iid` 区分，评论携带所属项目和槽位，核实与修复轮次按任务汇总。闸门 B 仅自动回复本次交付仓库的评论，并使用对应提交号。全部仓库查询成功且 MR 均已合并或关闭后，才允许自动回收干净槽位。
     半自动模式下，后台在最新评论静默 `quiet_window_sec` 后的首次空闲轮询，合并调用一次审查引擎只读核实未处理评论。
     每条评论在启动时持久化 `triage_attempted`，包括升级前积压的未核实项。失败、遗漏或范围不明均不自动重试，可手动重新核实。
     仅拉取、无新增核实项和已开启 `auto_fix` 的任务不增加这轮 AI 调用。自动核实不触发修复、回复或新的报告通知。
     每条结论保存在对应评论上，`mr-triage.md` 只记录最近一批，旧格式序号按该批的 `triage_report_ids` 对齐。
     原流程和 OpenSpec 共用验收清单。工作台仅保留本批手调项，其他项随核实结论重算。不手调时省略 `retest_ids`。
     MR 修复后合并推荐或手调项、主流程、失败与修订项以及实际影响项。范围不明或实际高风险时完整回归，沿用无改动和纯文档的证据复用规则。
3. **每任务编排线程（`mt-task-{id}`，`daemon=True`）**：
   - 由 `PipelineRunner._spawn()` 在 `uvicorn` 进程内创建并登记到内存字典 `self._active_tasks`；
   - 通过 `subprocess.Popen(..., stdout=subprocess.PIPE)` 同步读取 AI CLI 的 `stream-json` 输出，负责：落盘轨迹、提取 `session_id`、实时费用/工具调用次数熔断、串联后续阶段与发送钉钉通知。

### 3.2 为什么重启会中断 & 未来如何演进为“热重启不断任务”
- **当前边界**：重启 `./run.sh` 前必须确认所有任务处于空闲/等待人工决策状态（`is_running == false`）；一旦在执行中途重启，内存中的 `_active_tasks` 与管道会断开，重启后页面显示「进程已失联，点右侧复位」。
- **后续演进方向（控制面 / 执行面解耦）**：
  - 将 `run_engine` 拆为独立进程组（`start_new_session=True`）或独立 `mt-worker` 守护进程；
  - AI CLI 的 `stdout` 直接重定向到磁盘 `raw.jsonl`，由轻量 wrapper 进程写 `pid` / `exit_code` 状态文件并负责阶段推进；
  - Web 控制面（`uvicorn`）仅 `tail` 磁盘文件与读 SQLite 状态——重启 Web/钉钉接入层代码时，正在运行的 AI 编码子进程零中断，重启后自动重新挂载展示实时轨迹。

---

## 4. 代码模块地图

| 模块 | 职责 |
|---|---|
| `mt_pipeline/app.py` | FastAPI 应用入口、生命周期管理、全部 REST/SSE API、图片附件上传/读取、极简全文阅读页 `GET /api/tasks/{id}/docs/{kind}`、会话轮次统计 |
| `mt_pipeline/seafile_docs.py` | 接单时从禅道正文、备注和用户补充里找 Seafile 文件链接，调用 `paths.seafile_download_script` 下载到 `docs/attachments/`，清单写在 `zentao.md` 原始描述之前。下载不到且本地没有同名文件时停在接单。文件夹等链接只列出，不下载 |
| `mt_pipeline/xlsx_text.py` | 用标准库把 xlsx 转成 Markdown 表格，标出划掉的内容和隐藏表，补齐纵向合并的单元格，解出表内图片 |
| `mt_pipeline/runner.py` | 11 阶段流水线核心状态机编排器（1.接单 ～ 9.交付主干 + 10.验收 + 11.上线协同）、需求解读自动衔接、跨阶段 Fresh Context 切换、构建锁排队等待与失败带错回炉、离开自测自动停本槽位服务、交付预检拦截安全回退闸门 B、预算熔断校验、节点摘要通知 |
| `mt_pipeline/engines.py` | 多引擎（`claude` / `agy` / `codex` / `mock`）无头命令行构造、流式输出解析、偶发网络重试、`--resume` 增量费用水位去重、熔断与取消控制 |
| `mt_pipeline/gates.py` | 确定性硬门禁：全局 `build-queue.sh` 构建锁与状态探测（含 `EXIT=3` 资源锁冲突零额度识别）、按槽位隔离停止受管本地服务、Maven/Gradle 命令推断、Surefire/JUnit 解析、交付证明（PoW）、范围漂移预检（含 `.jsp` 与 `jsp/js` 简写展开）、跨单改同文件冲突预警 |
| `mt_pipeline/db.py` | SQLite 持久化层与在线列迁移（`tasks`, `repo_slots`, `step_runs`, `task_events`, `task_messages`, `product_inquiries`） |
| `mt_pipeline/models.py` | 状态枚举 `TaskStatus` 与全部 API Pydantic 请求契约 |
| `mt_pipeline/config.py` | YAML 配置模型（`projects` 契约、`engines`、`pipeline`、`dingtalk_control`、`product_qa`、`mr_watch`、`quotas`、`repo_pool`） |
| `mt_pipeline/prompts.py` | 各阶段提示词模板（防失忆历史注入、项目契约注入、审查需求覆盖对照、跨阶段 Fresh Context 修复包） |
| `mt_pipeline/repo_pool.py` | 独立克隆仓库池管理、空闲干净槽位分配、多项目原子锁仓与回滚、忽略工具文件列表、分支创建与脏仓保护 |
| `mt_pipeline/local_tests.py` | 识别只供本地自测的新增测试文件，供交付勾选、接口校验、钉钉交付和 MR 草稿共用。依据是类注释写明临时、探针命名，以及 trade_cloud `AGENTS.md` 测试提交准入中可由程序确定的几条。既有测试的修改不受影响。正式交付在 `git add` 前把它们备份到任务目录 `local-tests/` 再从仓库清理，仍被引用时退回闸门 B |
| `mt_pipeline/multi_repo.py` | 只读阶段免独占锁参考仓解析、禅道题面与 `plan.md`（`TARGET_PROJECTS`）自动项目识别、跨多仓库绑定（`target_projects` / `bound_repos`）、多仓文件勾选键编码与合并 1 条禅道备注组装 |
| `mt_pipeline/workspace.py` | 任务产物目录（`docs/`、`sql/pending/`、`evidence/`、`handoff/`）初始化、11 份阶段报告顶部确定性注入 `> 更新时间` 与快照读取 |
| `mt_pipeline/requirement_sync.py`、`web/static/requirement-sync.js` | 首版方案建立基准。后续比较去掉更新时间的方案正文和批准补充要求，Web 与钉钉批准共用同一检查。旧单没有历史版本时，单轮视为初版，多轮提示补同步。手动同步复用任务锁，保留阶段和审批状态。同步复用只读 clarify 引擎，检查解读正文及 Mermaid 流程图块，失败恢复原文并允许重试。方案和解读的差异、触发方式及结果写入 `task_events`，由 `GET /api/tasks/{id}/requirement-sync/history` 按需读取。 |
| `mt_pipeline/dingtalk_bot.py` | 钉钉专属控制群 0 额度轮询引擎、指令解析、`@机器人` 前缀剥离、按章节分段发送全文、全维度调预算/切引擎/选产品/吸收回复 |
| `mt_pipeline/notifier.py` | 通知投递适配器：自定义群机器人 Webhook（含 HMAC-SHA256 加签）、`dws-wrapper` 群消息/文件、兼容通知脚本 |
| `mt_pipeline/product_qa.py` | 方案技术/业务问题自动拆分、钉钉项目表查产品/测试、建专项群/私聊发送与 5 分钟轮询防串单回读 |
| `mt_pipeline/mr_watch.py` | GitLab MR 评审意见 0 额度轮询、结构化只读核实分流（`fix`/`wontfix`/`ask_product`）、一键回复并 `Resolve`、多评论批量打包与熔断升级（墙钟超时熔断仅限 `auto_fix` 全自动模式） |
| `mt_pipeline/mr_deliver.py` | 工作区新增行尾空白自动清理与 `git diff --check` 预检、`mr-create.sh --dry-run` 预检与受控交付执行（逐文件 `git add`，绝不 `git add -A`） |
| `mt_pipeline/sql_risk.py` | 生产上线 SQL 提取（禅道【相关SQL】+ `sql/pending/` 防测试造数/回退注释污染，区分亿品 `ep` / 梦旋 `mx`）、非 SQL 人工待办提取（定时任务/授权/配置），以及执行方式建议：默认审核通过后立即执行 `AUTO`，加字段不看表大小；10 万行以上的表一次改 1000 行以上才晚上 22:00 定时 `TIMER`；删表、删字段、改名和没有默认值的必填新字段等人工执行 `MANUAL` |
| `mt_pipeline/odc_client.py` | OceanBase Developer Center（ODC 4.4.x）纯标准库客户端：SPKI 公钥解析与 RSA PKCS#1 v1.5 密码加密、XSRF 会话管理、生产库自动发现、单库(`ASYNC`)/多库(`MULTIPLE_ASYNC`)工单提交与 `--check` CLI 只读自检。工单状态的分类和中文名只在这里维护，提单防重、轮询、通知和页面共用 |
| `mt_pipeline/master_release.py` | 轮询提交通知群，识别提 master 消息。负责跨仓 MR 检索、冲突处理、SQL 预检、Master MR 转正及报告留存。自动监听和网页触发均不向源群或控制群推送进度 |
| `mt_pipeline/release_odc.py` | 只处理正式登记的待提单批次。全部 Master MR 合并、个人群通知成功后复用已确认的执行策略，定时时间按提单时刻重算。按库核验 SQL 指纹和历史工单，提交前落盘，结果不明时不自动重试。单库和多库请求均默认生成回滚备份 SQL。人工替换整批 DML 时仅使用本地台账指定的 DML 与只读核验附件，逐个校验文件摘要。`register_sql` 按最新 SQL 重新登记：失败、取消的旧单移入 `superseded_tickets` 并解除防重，执行成功的旧单继续占用指纹 |
| `mt_pipeline/odc_tickets.py`、`web/static/odc.js` | 「ODC 工单」页签和 `/api/odc/tickets*`。`classify` 按上线记录给出分组和下一步，上线台账的进度共用同一判断。打开页面时只读同步本人最近 50 条工单，只放内存、只用于显示，不改上线记录也不影响状态通知。「重新提单」先预览再确认，确认时重新核对 SQL 摘要，与轮询共用 `_exec_lock`，之后仍走合并、通知、防重和提单流程。有在途工单时接管，同一份 SQL 已执行成功时拒绝。闸门 B 的 SQL 执行方式确认也在这里（`/api/odc/delivery-sql`、`gateSqlBox`）：选择和 SQL 摘要存入 `extra_context.sql_strategy`，上线时由 `release_odc.apply_strategy` 取用，SQL 变过就取确认值与规则建议中更谨慎的 |
| ODC 状态监控 | 本地和外部正式上线记录共用 `release_followup.py` 的轮询。每 5 分钟通过 `odc_client.py` 的工单详情接口核验编号、业务类型和禅道号。创建或审核中作为初始状态，之后只通知实际观察到的变化。每张工单独立保存当前状态、上次通知状态和发送结果。刷新不发消息，重启不重放。查询失败保留上次状态。成功、失败、驳回、取消、终止及过期后停止查询，全部成功后再核验 SQL。未成功的工单阻止定时任务开启。 |
| `mt_pipeline/release_followup.py`、`web/static/release-followup.js` | 「11.上线」正式执行后的回读与操作共用 `POST /api/tasks/{id}/release-followup`。以原 SQL 指纹、工单 ID 和 MR 核验，刷新任务、台账和 `docs/master-release.md`。原执行日志留在轨迹。每五分钟复查尚未通知的合并记录，包括无 SQL、无定时任务的记录。发送前逐仓只读复核已知 Master MR 和同单其他提交人后补的 MR，关闭或查询失败不视为合并。转正、指派仍只操作本人 MR。外部单跟踪通知和已登记的 ODC 提单，不操作定时任务。轮询器从 `master_release.state_file` 恢复排期及两次发送状态 |
| `mt_pipeline/delivery_jobs.py` | 正式交付成功后，使用交付备注及本轮 trade_cloud 的 dev MR 核实新增 Handler、分支和分片能力。公共测试执行器与 `mttest` 共用 test 账号，按执行器和 Handler 串行查重，已有任务不改。新建任务始终暂停，结果写入交付回读、轨迹和交付通知。单个执行器失败不阻断另一个或重跑交付。 |
| `mt_pipeline/xxl_job.py`、`mt_pipeline/release_deployment.py` | 仅自动配置明确新增的每日空参数任务。调度中心登录读取公共 Agent 目录的 XXL-JOB 配置。新建时从工作区根目录下的 `ongoing/xxl-job/chooseChat.json` 读取「个人工作消息处理」的 `result.chatId`，群配置无效时不新建。建单后回读邮箱、群和暂停状态。全部合并并完成暂停配置后，EP / MX 于次日北京时间 09:00 进行开启检查，包括合并、SQL、工单、执行器心跳及两边注册日志。未通过保持暂停，五分钟后重查。人工确认部署可替代注册日志，其余检查仍执行。只启停，不立即触发。首跑失败通知「个人工作消息处理」。 |
| `mt_pipeline/release_reply.py` | 由傻妞1号向「个人工作消息处理」发送 Markdown。除「上线被拦」（`send_block_notice`）外，都要求 Master MR 已全部合并。复用 `paths.agent_root_dir` 下的 `config/dingtalk/daily-review-webhook.json`，与每日夸夸使用同一机器人。禁止回退到本人、测试群或研发控制群。dws 核对身份、`chooseChat.json` 的 `openConversationId` 与实时群名，核验失败不发送。合并通知和 EP、MX 均开启后的通知分别记录发送时间和正文摘要。明确拒绝时记录脱敏错误并于下轮重试。结果不明时只读核对群、机器人、时间、标题和正文，匹配后记下群消息时间。满 5 分钟、群记录完整且消息缺失、原文未变时，轮询最多补发一次。手动刷新和没有摘要的旧开启通知只核对，不补发。已合并历史记录不重放 |
| `mt_pipeline/zentao.py` | 禅道 Task/Bug 拉取、待办池扫描与 Markdown 渲染 |
| `mt_pipeline/acceptance_confirmation.py` | `POST /api/tasks/{id}/acceptance/confirm` 校验最新真实通过的执行 ID、报告摘要和人工确认。只给本人必测任务提供确认入口。使用任务互斥和上线锁，`acceptance_confirm` 记录执行状态。发送前后用 `ACCEPTANCE_NOTE` 事件持久化 `unverified` / `sent`，保存报告与附件摘要，调用 `acceptance_zentao.py` 发送。结果不明时只核实已有备注和附件，兼容旧版纯文本回读。核验生产 SQL 后转正并指派 `wupy`，不合并 MR。全部合并后按需提 ODC |
| `mt_pipeline/acceptance_zentao.py` | 独立进程复用配置的禅道 API 脚本登录并上传本轮脱敏 Markdown 快照。仅模板生成富文本，报告文本转义。验收确认回读备注并按禅道文件编号下载，SHA-256 与预览一致才允许上线 |
| `mt_pipeline/acceptance_policy.py` | `GET /api/tasks/{id}/acceptance/policy` 只读匹配项目表任务号和测试人员 ID。本人必测，其他人从「更多」选测，缺失或查询失败标记待确认。正式上线在 `MasterReleaseCoordinator` 统一重新核对，取最近编码、交付或验收记录，最新为真实引擎验收成功、人工确认且禅道已回读才满足必测条件。只读预检、已上线任务和无本地任务的外部单号不受影响 |
| `mt_pipeline/acceptance.py`、`acceptance_login.cjs`、`acceptance_preview.cjs`、`web/static/acceptance.js` | 独立「10.验收」。确认部署后，`POST /api/tasks/{id}/acceptance` 固定使用 Claude（命令白名单只对它生效），沿用自测预算、任务锁和中止机制启动无头 Chrome。Playwright 仅在临时目录保留最近一帧，`GET /api/tasks/{id}/acceptance/{run_id}/preview` 按任务和执行轮次展示画面。结束后关闭会话并清理预览，截图和报告在原处查看。验收保留交付状态，不触发上线 |
| `mt_pipeline/codex_cli.py` | 解析 `codex exec --json` 的会话、工具、回复、失败与 token 事件。只在收到 `turn.completed` 后交付最终回复，按工具条目 ID 计次。被拒命令遮蔽密钥后保留开头一段 |
| `mt_pipeline/quotas.py` | Claude OAuth / AGY CLI / Codex 套餐额度只读缓存查询。Codex 通过本机 app-server 标准输入输出调用 `account/rateLimits/read`，不创建对话 |
| `mt_pipeline/engine_models.py` | 各引擎可选模型与思考强度目录（`agy models` / `codex debug models` 实时拉取 + claude 内置别名，10 分钟缓存） |
| `mt_pipeline/plan_review.py`、`web/static/plan-review.js` | 方案复核。`_stage_analyze` 出稿后（续聊除外）或 `POST /api/tasks/{id}/review-plan` 触发，状态保持 `ANALYZING`。从 `plan_review.reviewers` 取与作者不同的前两家，以 `plan_review` 步骤并行只读运行，意见按 `plan-review-json` 代码块解析。有意见才由作者以 `analyze` 步骤统一查证一次。采纳和未采纳分别记为 `adopted` 和 `rejected`，重复意见以 `duplicate_of` 关联。技术缺证、缺项和失效引用记为 `unverified`。只有业务、范围或不可逆操作的明确问题记为 `ask_user`。裁决失败保留原稿并提示风险。记录里的 `plan_hash` 用于判断复核后方案是否又改过。只提示，不拦截批准 |
| `mt_pipeline/selftest_data_prep.py` | 后台测试数据并行准备协调器（与 `IMPLEMENT` + `BUILD_TEST` 并行）：阶段 A 按定稿方案走公共测试环境正常业务流程预造单据（数据库只读、不起本地 Java 服务、业务仓只读），阶段 B 在编码后 0 AI 额度解析 `TEST_DATA_DELTA` 按需增量补造，锁死外部三方 API 显式白名单门禁，进入 `SELFTEST` 前限时汇合软降级。引擎默认跟随自测，可用 `engines.prep_test_data` 单独指定 |
| `mt_pipeline/selftest_progress.py` | 自测检查点打卡 CLI（`init` / `set` / `show`，续测保护 `resuming` 防止 `init` 清空已通过项）与后台监控（失败/排查、超时未打卡控制群告警） |
| `mt_pipeline/prompt_limits.py` | 提示词的长度和用量约束。方案超长时保留自测验证清单，并写明已截断和完整文件位置。`usage_hint` 把工具次数和费用上限写进每个 AI 阶段的提示词 |
| `mt_pipeline/plan_layout.py` | 两层方案的章节要求。只用于还没有方案的新任务，后续改稿按附录标题识别并保持结构。`plan-review.js` 的 `renderPlan` 按同一标题收起附录 |
| `mt_pipeline/print_windows.py` | print 的 `auto_local` 首测及续测从 WSL2 调用原生 PowerShell 并将预检结果写入 `evidence/mt-print-*.json`。自测引擎按用例调用 `probe / prepare / launch / stop`，从 `windows_print_template` 只复制 exe 和 JRE，配合 WSL 本轮 Maven 包、回环 FTP 与更新代理，在独立目录启动。启动前复查桌面会话、进程、9898 及共享录像目录。退出仅匹配本轮路径和会话。设备枚举不代表验收通过。mock 不执行 Windows 命令。 |
| `mt_pipeline/stage_results.py` | 解析编码完成度，识别待核对的表结构变更，核验自测打卡和本轮交付证据 |
| `mt_pipeline/rework.py` | 提取固定验收清单，比较多仓返工前后实际改动，决定是否复用证据和复测哪些场景 |
| `mt_pipeline/code_baseline.py` | OpenSpec 的代码基线。分析前更新参考仓，批准时和编码前核对方案涉及的文件是否变化 |
| `mt_pipeline/openspec_flow.py` | OpenSpec 单仓模式。合并分析、隔离追问、保存版本，核验审批、编码基线与验收修订。 |
| `mt_pipeline/spec_library.py` | 在仓外按项目检索现行规则，按批准版本合并、严格校验、备份和归档。 |
| `mt_pipeline/openspec_offline.py` | 临时副本中运行 OpenSpec 严格校验并回读开发步骤和验收表。独立回放的模拟证据不参与真实任务判定。 |
| `mt_pipeline/case_revision.py`、`web/static/case-revision.js` | 合并 MR 验收建议、自动追加补测或人工修订预期、同步文档和复测范围 |
| `mt_pipeline/selftest_timeout.py` | 自测「按打卡续期」超时策略：连续 `selftest_idle_timeout_min` 分钟无打卡/报告落盘才终止（取代固定 1800s 硬顶），每满 `selftest_long_run_alert_min` 分钟控制群提醒一次 |
| `mt_pipeline/trace.py` | 结构化 `events.jsonl` 轨迹写入与读取、SSE 实时广播、每轮提示词文件路径 |
| `mt_pipeline/cron_admin.py` | 定时任务工作台：当前用户 crontab 逐行解析/渲染（round-trip 不丢行）、调度大白话 + 下次运行（`croniter`）、日志尾、暂停/恢复/编辑/新增/删除的 diff 预览与「备份→`crontab <file>`→回读」写入、`base_hash` 防并发覆盖、立即执行（独立会话）；`/api/cron*` 路由由本模块提供，`app.py` 仅 `include_router` |
| `mt_pipeline/cron_ai.py` | 定时任务单条 AI 助手：分析给建议（只读引擎 `cron_admin.ai`）→ 用户编辑计划与可改文件清单 → 后台执行（`cron_admin.ai_exec`，claude 工具白名单：只编辑已有文件 + 语法检查类命令）→ 校验 crontab 工作副本并经 `CronAdmin.apply` 安装 → 脚本/crontab diff、计划外变动提示、一键回滚；同一时间只允许一个执行任务；`/api/cron/ai*` 路由 |
| `mt_pipeline/memory_web.py` | 本地记忆库看板页签（`memory_web.enabled` 控制显隐与路由挂载）：按需拉起本机 `mem web` 子进程并同源反代（`/api/memory/*`，自动改写 API 前缀与亮色嵌入样式，0 AI 额度），只读检测 Claude / AGY / Codex 记忆开关与 Hook 状态 |
| `web/index.html`, `web/static/app.js`, `web/static/style.css` | 单页控制台前端（无构建步骤、本地 `marked` + `DOMPurify` + `mermaid.min.js`）：顶部「任务工作台 / Master 上线 / 流程图 / 定时任务 / 记忆库（按配置显隐）」页签各管各的内容（KPI 卡片、仓库池总览、任务按钮只在任务工作台），AI 套餐额度常驻标题栏下一行；11 节点点击直达视图（含 `已交付·待测 / 已提Master / 已上线` 细分状态徽章）、待确认问题逐条分流拍板、引擎/预算一体弹窗 |
| `web/static/pick-list.js` | 审查意见和复测场景的逐条勾选清单，供审查决策区、「提意见改代码」弹窗和 MR 合并修复使用。MR 复测场景的预选规则与 `rework.suggest_retest` 一致 |
| `web/static/workbench.js` | 前台提交通过原生模态对话框防止重复操作，响应、异常或等待超时后解锁。后台读请求与启动时的额度同步不锁屏。提供刷新按钮反馈、详情加载占位、失败重试和窄屏队列切换 |
| `web/static/selftest-issues.js` | 按自测打卡明细分组展示失败和阻塞，点击后定位到自测进度中的检查点。保留后端判定及原有重跑入口。 |
| `web/static/release.js` | 任务工作台「11.上线」节点面板与顶部全局「🚀 Master 上线」页签前端：单任务生产 SQL 核验与 Master MR 转正控制台（渲染 `docs/master-release.md` 报告）、通知群监听状态、任意外部禅道单号预检/提交、流水台已交付待上线候选池、历史执行台账及跨系统直达跳转。工单只显示一行状态，处理入口在 `odc.js` |
| `web/static/cron.js` | 「⏰ 定时任务」页签前端：列表（生效在前）、diff 确认写入、日志/立即执行、每行「🤖 AI」弹框（需求 → 计划可编辑 → 执行进度轮询 → 报告/diff/回滚）；依赖 `app.js` 的 `api` / `esc` / `toast` / 弹窗工具 |
| `web/static/memory.js` | 「🧠 记忆库」页签前端：展示 Claude / AGY / Codex 记忆开关与本地 Hook 状态徽标，并同源内嵌完整 `mem web` 看板 |

---

## 5. 数据持久化与目录布局

```text
mt/
├── config.yaml                      # 本机私有配置（已 gitignore）
├── config.example.yaml              # 脱敏配置模板
├── data/
│   ├── mt_pipeline.db               # SQLite 主库（6 张表）
│   ├── dingtalk_control_state.json  # 控制群轮询游标与已消费 msg_id 去重集
│   ├── master_release_state.json    # 提交通知群轮询游标、ODC 已提工单指纹去重集与已转正 MR 台账
│   ├── server.log                   # uvicorn 运行日志
│   ├── crontab-backups/<时间戳>.txt  # 定时任务工作台每次写入前的 crontab 备份
│   ├── cron-runs/<时间戳>-L<行号>.log  # 「立即执行」输出
│   ├── cron-ai-runs/<任务id>/         # 单条任务 AI 执行：state.json、prompt.md、engine.log、crontab 工作副本、backup/
│   └── logs/
│       ├── task-{id}-{stage}-{run}.log           # 引擎原始 stdout/stderr 日志
│       ├── task-{id}-{stage}-{run}.events.jsonl  # 结构化实时轨迹事件
│       └── task-{id}-{stage}-{run}.prompt.md     # 本轮发给引擎的完整提示词
└── ~/agent-workspace/{tasks|bugs}/{zentao_id}-{slug}/  # Task 用 tasks，Bug 用 bugs，已绑定的历史目录按 workspace_dir 读取
    ├── docs/
    │   ├── zentao.md                # 工单原文与补充说明
    │   ├── attachments/             # 接单时下载的 Seafile 文件，Excel 另转一份 .md 给 AI 读
    │   ├── requirement.md           # 大白话 + Mermaid 业务流程图需求解读
    │   ├── plan.md                  # 实施方案（闸门 A 审批对象）
    │   ├── plan-review.md / .json   # 方案复核记录（最近一轮）
    │   ├── implement-report.md      # 编码实现报告
    │   ├── build-test-report.md     # 编译与单测硬门禁报告
    │   ├── selftest-data.md         # 并行准备的测试数据清单（正常业务流程预造单号与核验快照）
    │   ├── acceptance.md            # 公共测试环境验收报告，最终截图在 evidence/acceptance-<run_id>.png
    │   ├── selftest-report.md       # 自测报告
    │   ├── selftest-progress.json   # 自测检查点打卡进度（重跑时旧文件另存 .prev.json）
    │   ├── code-review.md           # 独立代码审查与需求覆盖对照
    │   ├── mr-triage.md             # MR 评审意见只读核实与结构化分流报告
    │   ├── mr-draft.md              # MR 交付草稿汇总预览
    │   ├── mr-draft.json            # Commit/MR/禅道备注草稿与建议文件清单
    │   └── master-release.md        # 11.上线核验与 ODC 工单/Master MR 转正报告
    ├── sql/pending/                 # 待人工审核/执行的 DDL/DML 脚本
    └── evidence/                    # 真实自测截图（含绿框角标高亮，支持 dt40/dt50 子目录）
        └── .chat/                   # 聊天与钉钉讨论贴图（与自测证据图物理隔离）
```

---

### 单仓 OpenSpec 模式

手工建单和收件箱的每一行均可选 `planning_mode=openspec`。缺省为 `legacy`，历史任务沿用原流程。
模式保存在任务的 `extra_context` 中。OpenSpec 由本机 CLI 执行，新版生成前先检查依赖。
只读分析用 Codex，演练可选 mock。一次调用同时生成需求、设计、验收场景和开发步骤，编码引擎仍单独选。
自动复核沿用现有配置，由 Codex 统一裁决。追问使用独立会话，按 Ctrl+Enter 仅追问。
追问超时或熔断时，中途记录和会话会存进对话并标明没答完，不算正式回答，可以接着问。
复核采纳后只提交改动字段，复用原规格和长期引用，通过校验才发布新版。旧版不能批准，新版不再自动复核。
复核记录绑定最终版本和方案摘要。没有实质改动、裁决失败或校验失败时沿用原版。

实例根目录为 `~/agent-workspace/{tasks|bugs}/<禅道号>-<标题>/runs/mt-<流水线任务ID>/`。

| 相对位置 | 用途 |
| --- | --- |
| `docs/zentao.md`、`docs/attachments/`、`evidence/.chat/` | 接单输入、下载的需求资料和聊天图片 |
| `docs/requirement.md`、`docs/plan.md` | 当前生效的需求解读和实施方案，网页只读 |
| `versions/<版本>/` | 保存该轮 zentao.md、feedback.md、source.json 和两份阅读稿 |
| `versions/<版本>/openspec/changes/mt-<流水线任务ID>/` | proposal.md、design.md、specs/business/spec.md 和 tasks.md |
| `docs/`、`evidence/` | 沿用原有的复核、编码、构建和自测报告及证据，业务改动仍在仓库池 |

当前版本由数据库 `extra_context.openspec` 指定，禁止按目录更新时间推断。
严格校验、回读步骤与验收表成功后才发布。旧页、未处理产品回复、输入或规格不一致均阻止批准。
审批回网页进行，批准绑定版本、验收项及授权。
生成新版前，`code_baseline.py` 将停在主干、干净且未被其他任务锁定的参考仓快进到最新。其他 OpenSpec 分析正在读取时跳过，拉取失败按本地代码继续，均记录 `REFERENCE_REPO_SYNC`。
批准时先拉取主干，编码分支切好后再核对一次。只有方案涉及的文件（按文件名匹配）变化才拦截，须更新方案并重新批准。其他新提交放行，记录 `SPEC_BASELINE_OK`。无法比较或方案没写文件时拦截。
测试依据仍是 Pipeline 的构建、审查、自测进度和证据。规格校验和步骤清单均不能证明业务通过。
修订已有验收预期或追加补测会生成新版本，变更项必须重测。

### OpenSpec 长期规格

根目录为配置的 `agent_workspace_root/ongoing/openspec/projects/<项目>/`。同项目不同代码槽位共享规则。
只检索 `specs/<业务模块>/spec.md`。旧档、未完成任务、实验和原样备份分别存放，均不自动注入提示词。

1. 分析和更新方案时，按标题、补充要求和禅道正文匹配本项目条款。最多 5 条，正文合计不超过 5200 字符。
   版本里的 `library.json` 固定引用原文和模块校验值。方案页「本版引用」显示快照，关键词查询显示当前规则。
2. 方案列出目标模块和替换关系。新增保留其他规则，替换须指定已引用的完整条款，并覆盖原场景。
   批准和首次编码前核对基线。编码、自测按需读取本版引用，历史规则仍须与当前代码和确认的验收核对。
3. 正式交付和提 Master 分别记录规格版本。第 11 阶段核验所有 Master MR 已合并、无待执行 SQL、
   无未解决的验收等问题，且与批准版本一致后，才允许更新。仅预检、交付或轮询到合并都不够。
4. 同项目串行归档。合并结果通过 OpenSpec 严格校验后，先在 `archive/mt-<ID>-<版本>/` 保存
   `version/`、`before.md`、`after.md` 和 `record.json`，再原子替换现行规格。重复执行不会追加相同场景。
   其他任务先更新同一模块时保留现行文件并报告冲突。上线页「重试本地归档」只处理本地快照和规则，
   不重新提 MR、执行 SQL 或发送通知。合并及 SQL 核验不代表已经验证生产业务效果。

## 6. 核心工程护栏设计

1. **会话与上下文治理**：
   - 同阶段小微调（闸门 A 续聊、第 1 轮构建失败）走 `--resume` 省额度；
   - 跨阶段打回（审查 P0 阻断、人工自测打回、MR 评审修复、第 2 轮构建失败）默认切 **Fresh Context**，避免长会话上下文腐化；
   - 方案讨论按 `step_runs` 真实 `session_id` 精确统计「第 X 次会话 · 第 Y 轮」，开启新会话后腐化提示立即清零；
   - 按任务/阶段动态切换不同 AI 引擎（如 `claude` → `codex`/`agy`）时，自动清理该阶段旧 `session_id` 防止跨 CLI 恢复冲突。
   - Codex 用标准输入传递提示词，`thread.started` 返回的 ID 存入阶段会话。自动续聊用 `codex exec resume`，终端接管用 `codex resume`。首次及续聊均显式设置沙箱，编码和自测只附加任务产物目录及本任务已锁定仓库，造数仅以产物目录为工作区。
2. **多层成本与行为熔断**：
   - Codex 只上报 token 用量，不计入美元累计值。工具次数和超时限制仍生效。
   - 单任务累计总预算上限 + 单阶段单轮费用上限（`--max-budget-usd`）+ 单阶段工具调用轮次上限；
   - `--resume` 续聊通过会话成本水位做增量差值计费，避免重复累加历史会话费用；
   - 网页与钉钉群均支持随时微调预算、设为不限或切换引擎。
3. **钉钉群控双向分离**：
   - **发消息**：优先走群自定义机器人 Webhook，全部显示在群左侧机器人气泡，且续聊完成时直接推送 AI 本轮增量回复（不重复刷方案开头静态摘要）；长文档由左侧机器人按章节分段发送并附极简排版阅读页链接；
   - **收指令**：通过 `dws-wrapper` 只读轮询群主本人消息，自动跳过机器人前缀、已发送消息 ID 与文件消息，并自动剥离引用机器人时钉钉附带的 `@机器人名` 前缀。
