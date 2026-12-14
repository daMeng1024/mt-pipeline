"""各 AI 阶段的 Prompt 构造器：支持初次运行、原会话续聊、编译失败自动回炉、审查意见修复。"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.workspace import TaskWorkspace

CHAT_REPLY_START = "<!-- CHAT_REPLY_START -->"
CHAT_REPLY_END = "<!-- CHAT_REPLY_END -->"


def split_chat_reply_and_plan(raw_output: str) -> Tuple[str, str]:
    """拆分模型输出中的「本轮对话直接回复」与「完整 Markdown 实施方案」。"""
    text = (raw_output or "").strip()
    if not text:
        return "", ""
    m = re.search(
        r"<!--\s*CHAT_REPLY_START\s*-->(.*?)<!--\s*CHAT_REPLY_END\s*-->",
        text,
        flags=re.S | re.I,
    )
    if m:
        reply = m.group(1).strip()
        plan = (text[: m.start()] + "\n" + text[m.end() :]).strip()
        return reply, plan or text

    # 若模型未带分隔标记，自动从方案中抽一段简明要点作为对话气泡，避免只展示冷冰冰的占位句
    bullets: List[str] = []
    for ln in text.splitlines():
        s = ln.strip()
        if not s or s.startswith("#") or s.startswith("|") or s.startswith("```"):
            continue
        bullets.append(s)
        if len(bullets) >= 4:
            break
    fallback_reply = (
        "已更新实施方案（`docs/plan.md`），核心要点：\n"
        + "\n".join(f"- {b.lstrip('-*• ').strip()[:140]}" for b in bullets)
        if bullets
        else "已更新实施方案（`docs/plan.md`）。"
    )
    return fallback_reply, text


def render_plan_history_memory(
    history_messages: Optional[List[Dict[str, Any]]],
    prev_plan: str = "",
    *,
    exclude_latest_user_text: str = "",
    include_prev_plan: bool = True,
) -> str:
    """汇总历史所有用户已确认决策与最新版 plan.md，防止新开会话或上下文压缩后“失忆”。"""
    user_turns: List[Tuple[str, str]] = []
    seen_last = ""
    for m in history_messages or []:
        if m.get("stage") != "analyze" or m.get("role") != "user":
            continue
        content = str(m.get("content") or "").strip()
        if not content or content == seen_last:
            continue
        seen_last = content
        user_turns.append((str(m.get("created_at") or ""), content))

    # 避免和本轮“用户最新回复”重复贴两次
    if (
        exclude_latest_user_text.strip()
        and user_turns
        and user_turns[-1][1] == exclude_latest_user_text.strip()
    ):
        user_turns = user_turns[:-1]

    blocks: List[str] = []
    if user_turns:
        lines = [
            "## 历史对话与已拍板决策（最高优先级，严禁遗忘或回退！）",
            "以下按时间顺序列出用户此前所有已确认的口径与要求，本轮必须完整继承保留（除非用户本轮明确修改）：",
        ]
        for idx, (ts, content) in enumerate(user_turns, 1):
            ts_tag = f" [{ts}]" if ts else ""
            lines.append(f"### 历史第 {idx} 轮用户确认{ts_tag}\n{content}")
        blocks.append("\n".join(lines))

    if include_prev_plan and (prev_plan or "").strip():
        blocks.append(
            "## 当前最新版实施方案（在此基础上增量修订，保留全部已核实代码证据与已拍板结论，勿推倒丢项）\n"
            f"{prev_plan.strip()[:12000]}"
        )

    return ("\n\n" + "\n\n".join(blocks) + "\n") if blocks else ""


def render_project_harness_block(config: AppConfig, project: str) -> str:
    """将 config.yaml 中该项目的标准化契约（规则、启动脚本、入口）注入提示词。"""
    proj_cfg = config.projects.get(project)
    if not proj_cfg:
        return ""
    lines = [f"## 本机项目标准化契约（{project}）"]
    if proj_cfg.local_start_script:
        lines.append(f"- 受管本地启动脚本：`{proj_cfg.local_start_script}`")
    if proj_cfg.health_url:
        lines.append(f"- 本地验证入口：`{proj_cfg.health_url}`")
    if proj_cfg.default_test_cmd:
        lines.append(f"- 默认构建/单测命令：`{proj_cfg.default_test_cmd}`")
    if proj_cfg.rules:
        lines.append("- 项目必守红线：")
        for r in proj_cfg.rules:
            lines.append(f"  - {r}")
    return "\n".join(lines) + "\n"


def build_analyze_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    feedback: str = "",
    history_messages: Optional[List[Dict[str, Any]]] = None,
) -> str:
    zentao_md = workspace.read_text(workspace.zentao_md_path)
    prev_plan = workspace.read_text(workspace.plan_path)
    memory_block = render_plan_history_memory(
        history_messages,
        prev_plan,
        exclude_latest_user_text=feedback,
        include_prev_plan=True,
    )
    feedback_block = ""
    if feedback.strip():
        feedback_block = (
            "\n## 用户本轮补充 / 纠偏意见（最高优先级）\n"
            f"{feedback.strip()}\n"
        )

    harness_block = render_project_harness_block(config, task.get("project", ""))

    return f"""你是用户的 WSL2 研发自动化代理，当前处于【阶段 2：只读分析与方案设计（ANALYZE）】。

## 强约束（必须遵守）
1. **严格只读**：禁止修改任何业务仓库代码、禁止切分支/提交、禁止写数据库、禁止发外部通知。
2. 查符号、调用链和影响面时，若仓库存在 `.codegraph/`，优先使用 `codegraph` 定位，再局部读代码。
3. 禅道正文和历史备注默认是待验证线索，必须以当前仓库代码、配置、只读数据库（ep-mysql-search）或只读日志（ep-log-search）核实为准；没有证据的推断必须标注为“假设”。
4. 方案必须坚持**最小改动**：优先复用现有字段、枚举、Service、工具类与流程；每新增一个字段/方法/接口/配置，写一句“为什么不能复用现有的”。
5. 全文使用中文，正文精炼（约 60~100 行），开头 3~5 行必须用大白话讲清：问题是什么、改哪里、对业务有什么影响。
6. **禁止走交互式 Plan Mode 写盘**：不要把方案写入 `~/.claude/plans/`，不要调用 `ExitPlanMode`，直接在本轮最终回复中输出内容即可。
7. **禁止遗忘已拍板结论**：若下方存在「历史对话与已拍板决策」或「当前最新版实施方案」，必须全部继承其中已确认的口径，不得推翻或漏掉。

{harness_block}## 任务信息
- 禅道编号：{task['item_type']}-{task['zentao_id']}（{task['zentao_url']}）
- 目标项目：{task['project']}
- 分配仓库：{repo_path}
- 产物目录：{workspace.dir}

## 禅道与用户补充资料
{zentao_md[:6000]}
{memory_block}{feedback_block}

## 输出要求
请按以下两段格式直接输出最终回复（调度台会自动拆分：第一段显示在聊天对话气泡里，第二段完整落盘到 `{workspace.plan_path}`）：

第一段（聊天区简明回复，必须用这两个 HTML 注释标签包裹）：
{CHAT_REPLY_START}
用 3~8 行大白话直接回应用户本轮的问题/决策（若为首轮分析则简述核心结论与最关键的待确认点），明确说明已记住哪些拍板结论、还差哪几项待确认。
{CHAT_REPLY_END}

第二段（紧接在 `{CHAT_REPLY_END}` 之后，完整的 Markdown 实施方案）：
1. 开头大白话摘要（问题是什么 / 改哪里 / 业务影响）
2. 已拍板决策清单（累计保留用户每一轮确认过的结论；首轮尚无拍板可省略）
3. 根因或业务口径核实（附代码文件与行号、数据证据）
4. 最小改动方案（列出具体文件、方法与复用说明；若有 DDL/配置变更单独列明）
5. 自测验证清单（具体到单测类、页面入口/接口、预期数据变化；同时给出推荐自测模式：`unit_only` / `auto_local` / `manual_local`）
6. 待确认取舍点（**必须明确拆成两个小节**，已确认项移出，没有则写“无”）：
   - `### 5.1 技术/研发待确认`：只放表字段关联、DDL 策略、并发/缓存、兼容/架构等需开发自己拍板的技术问题；
   - `### 5.2 业务/需求待确认（问产品）`：只放业务口径、规则、原型差异、按钮权限、交互等需产品拍板的问题；**必须写成产品看得懂的大白话**（禁止出现 `.java` 类名、代码行号、数据库表名/字段名），每条给出我方推荐方案，方便产品直接按序号回复确认。
"""


def build_plan_chat_resume_prompt(
    *,
    workspace: TaskWorkspace,
    user_message: str,
    history_messages: Optional[List[Dict[str, Any]]] = None,
) -> str:
    """在原 ANALYZE 会话上多轮续聊，省 token 不重扫全仓，同时显式回灌历史已拍板决策防上下文压缩失忆。"""
    memory_block = render_plan_history_memory(
        history_messages,
        prev_plan="",
        exclude_latest_user_text=user_message,
        include_prev_plan=False,
    )
    return f"""用户针对实施方案回复了以下最新取舍结论或追问（请基于已有上下文继续，严格保持只读不改业务代码）：

## 用户本轮最新回复（最高优先级）
{user_message.strip()}
{memory_block}
## 本轮执行要求
1. 若有需要补查的细节，先用只读工具核实；**不要写入 `~/.claude/plans/`，不要调用 `ExitPlanMode`**。
2. **禁止遗忘前面几轮已拍板的结论**：必须在方案中的「## 已拍板决策」小节累计保留历史每一轮确认的口径，只更新/移出本轮新确认的项。
3. 请严格按两段格式直接输出：
   - 第一段用 `{CHAT_REPLY_START}` 和 `{CHAT_REPLY_END}` 包裹：用 4~10 行大白话**逐条直接回答用户本轮提出的每个问题/决策**，并列出本轮改动了方案哪几处、还剩哪几项待确认（这段会直接显示在控制台对话气泡里）。
   - 第二段紧接在 `{CHAT_REPLY_END}` 之后：输出**更新后的完整 Markdown 实施方案**（将直接保存覆盖 `{workspace.plan_path}`），已拍板的待确认项移出 `5.1/5.2` 并明确写入正文。
"""


def build_implement_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    extra_instructions: str = "",
) -> str:
    plan_md = workspace.read_text(workspace.plan_path)
    extra_block = (
        f"\n## 用户批准方案时附加的要求\n{extra_instructions.strip()}\n"
        if extra_instructions.strip()
        else ""
    )

    harness_block = render_project_harness_block(config, task.get("project", ""))

    return f"""你是用户的 WSL2 研发自动化代理，当前处于【阶段 3：编码实现（IMPLEMENT）】。

## 强约束（必须遵守）
1. 只在已分配仓库 `{repo_path}` 的当前分支 `{task.get('branch_name', '')}` 上做**最小改动**；禁止建 git worktree、禁止 `git commit`、禁止 `git push`、禁止修改无关文件或整文件格式化/改行尾。
2. 严格按已批准的方案实现代码和对应聚焦单元测试；若涉及 DDL/配置 SQL，**不要放进业务仓库 git diff**，写入 `{workspace.sql_pending_dir}`（DDL 不写 `AFTER`、表级选项只写 `COMMENT` 和 `TABLEGROUP='total'`）。
3. 本阶段结束后，流水台程序会**独立按项目契约执行编译和聚焦单测（BUILD_TEST 硬门禁）**；你只需专注把代码和单测写正确，不要绕过构建锁直接跑重构建。
4. 严禁虚报未执行过的验证。

{harness_block}## 任务上下文
- 禅道：{task['item_type']}-{task['zentao_id']} | 标题：{task['title']}
- 仓库：`{repo_path}` | 分支：`{task.get('branch_name', '')}`

## 已批准实施方案（{workspace.plan_path}）
{plan_md[:8000]}
{extra_block}

## 输出要求
完成代码和单测编写后，把改动清单与说明写入 `{workspace.implement_report_path}`（并在回复中给出简洁总结）：
- 实际修改与新增的文件清单（含单测类全路径）
- 核心改动要点与方案差异（如有）
- 待执行 SQL 文件路径（如有）
"""


def build_fix_build_failure_resume_prompt(
    *,
    workspace: TaskWorkspace,
    build_command: str,
    error_tail: str,
    round_num: int,
) -> str:
    """编译或单测硬门禁失败后，带真实错误尾段喂回原编码会话自动修复。"""
    return f"""流水台的确定性构建/单测门禁（BUILD_TEST）执行失败（第 {round_num} 轮自动修复）。

## 实际执行命令
```bash
{build_command}
```

## 失败输出尾段
```text
{error_tail[-3500:]}
```

请直接定位并修复上述编译或单测失败问题（最小改动，不提交、不 push），修完后更新 `{workspace.implement_report_path}` 简要说明修复点。修复完成后流水台会再次自动执行 BUILD_TEST 验证。
"""


def build_fix_review_resume_prompt(
    *,
    workspace: TaskWorkspace,
    review_md: str,
    user_note: str = "",
) -> str:
    """独立代码审查发现阻断问题，经用户批准后喂回原编码会话修复。"""
    note_block = (
        "\n## 用户补充与筛选指令（最高优先级）\n"
        f"{user_note.strip()}\n"
        "（注意：若用户明确指定只改其中某几条、或排除某几条，请严格按用户要求执行，跳过被排除条目并在报告中注明。）\n"
        if user_note.strip()
        else ""
    )
    return f"""独立代码审查发现需要修复的问题，用户已指示按审查意见修复（最小改动，只修确凿问题，不借机重构，不提交不 push）：

## 独立审查报告
{review_md[:5000]}
{note_block}

请逐项核实并修复真实缺陷（若某条审查意见与事实不符，在 `{workspace.implement_report_path}` 中用代码证据说明原因即可），完成后流水台会自动重跑 BUILD_TEST 与 REVIEW。
"""


def build_fix_fresh_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    reason_label: str,
    issue_details: str,
    diff_bundle: str,
    user_note: str = "",
) -> str:
    """跨阶段打回 / MR 评审意见 / 多轮构建失败的全新上下文（Fresh Context）精炼修复提示词。"""
    plan_md = workspace.read_text(workspace.plan_path)
    harness_block = render_project_harness_block(config, task.get("project", ""))
    note_block = (
        "\n## 用户补充与筛选指令（最高优先级）\n"
        f"{user_note.strip()}\n"
        "（注意：若用户明确指定只改其中某几条、或排除某几条，请严格按用户要求执行，跳过被排除条目并在报告中注明。）\n"
        if user_note.strip()
        else ""
    )

    return f"""你是用户的 WSL2 研发自动化代理，当前处于【全新上下文定点修复（{reason_label}）】。
为避免旧长会话上下文腐化，本次已为你开启全新会话，并附上批准方案、当前分支真实 diff 与待修问题清单。

## 强约束（必须遵守）
1. 只在已分配仓库 `{repo_path}` 当前分支 `{task.get('branch_name', '')}` 做**最小定点修复**；禁止 `git commit`、禁止 `git push`、禁止修改无关文件或格式化。
2. 逐条核实下面的问题清单：确凿缺陷直接修复并补齐/更新单测；若某条意见与代码事实不符，在 `{workspace.implement_report_path}` 中用文件行号证据说明即可。
3. 修复完成后，流水台会重新执行 BUILD_TEST、自测与独立审查，并停在闸门 B 等待人工确认（绝不自动 push）。

{harness_block}## 任务信息
- 禅道：{task['item_type']}-{task['zentao_id']} | 标题：{task['title']}
- 仓库：`{repo_path}` | 分支：`{task.get('branch_name', '')}`

## 已批准方案摘要（{workspace.plan_path}）
{plan_md[:4500]}

## 当前分支改动差异
{diff_bundle[:14000]}

## 待修复问题清单（{reason_label}）
{issue_details[:6000]}
{note_block}

## 输出要求
修复完毕后，更新 `{workspace.implement_report_path}`，逐条记录本次修复点（或核实不需改动的证据）与涉及文件。
"""


def build_mr_triage_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    comments_text: str,
    diff_bundle: str,
    user_note: str = "",
) -> str:
    """MR 评审意见只读核实提示词：逐条对照真实代码、禅道需求与批准方案，给出改/不改建议，绝不改业务代码。"""
    zentao_md = workspace.read_text(workspace.zentao_md_path)
    plan_md = workspace.read_text(workspace.plan_path)
    harness_block = render_project_harness_block(config, task.get("project", ""))
    note_block = f"\n## 用户重点关注说明\n{user_note.strip()}\n" if user_note.strip() else ""

    return f"""你是用户的 WSL2 研发独立技术顾问，当前处于【MR 评审意见只读核实（MR_TRIAGE）】。
审核人在 GitLab MR 上提出了多条评论，其中可能包含真实缺陷、重复意见、误报或与原需求口径冲突的建议。请你**严格只读核实每一条**，帮助用户决定哪些要改、哪些不用改。

## 强约束（必须遵守）
1. **严格只读**：绝不修改仓库 `{repo_path}` 中任何业务代码、配置或测试文件；禁止 `git commit`、`git push`、禁止执行写操作。
2. **以代码和需求事实为准**：必须回读评论提到的实际文件与行号，对照禅道原需求与已批准方案，不能仅凭评论字面盲从。
3. **指出重复与误报**：若多条评论说的是同一件事（如不同审核人提了同一个点），请在汇总表中明确标注「与第 X 条重复」。
4. 仅把最终中文核实报告写入 `{workspace.mr_triage_path}`（并在最终答复中输出完整正文）。

{harness_block}## 任务信息
- 禅道：{task['item_type']}-{task['zentao_id']} | 标题：{task['title']}
- 仓库：`{repo_path}` | 分支：`{task.get('branch_name', '')}`

## 禅道原始需求摘要（{workspace.zentao_md_path}）
{zentao_md[:3500]}

## 已批准实施方案摘要（{workspace.plan_path}）
{plan_md[:3500]}

## 当前分支改动差异
{diff_bundle[:12000]}

## 待核实的 MR 评审意见清单（编号与群内列表一致）
{comments_text[:8000]}
{note_block}

## 输出格式要求（写入 `{workspace.mr_triage_path}`）
请使用简洁中文 Markdown，严格包含以下两节：

### 1. 核实结论总览（必须放在最前面，方便钉钉直接阅读）
用编号列表逐条对应上面 1..N（不要改变原序号）：
- `1. [建议必改 / 建议改 / 建议不改 / 需确认] <一句话结论与核心原因>`
（每条控制在 1~2 句话内，直说真假、有没有风险、和原需求是否一致，并给出最终「推荐修改序号清单」，如 `推荐修改：2、3、4、6；建议跳过：1、8`）

### 2. 逐条代码与需求核实依据
按原序号 `1..N` 逐条列出：核对的文件/行号、代码实际表现、为何建议改或不改（若建议不改，顺带给一句可直接回复给 MR 审核人的礼貌解释）。
"""


def build_selftest_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
) -> str:
    plan_md = workspace.read_text(workspace.plan_path)
    build_md = workspace.read_text(workspace.build_test_report_path)
    harness_block = render_project_harness_block(config, task.get("project", ""))

    return f"""你是用户的 WSL2 研发自动化代理，当前处于【阶段 5：本地受管自测与证据采集（SELFTEST）】。

## 强约束（必须遵守）
1. 禁止只做“服务启动/登录冒烟”，必须按方案中的业务场景进入真实入口验证，并查库/查日志回读确认结果。
2. 后端微服务必须走项目契约中声明的受管启动脚本，禁止直接起裸 `java -jar`；调本地接口加 `curl --noproxy '*'`。
3. **严格保护外部正式环境**：绝不触发真实三方下单/提交/取消，遇到此类边界只能用只读/mock/单测覆盖并如实标明未覆盖原因。
4. 自测完成后：**保留本地服务继续运行**、**保留自测数据痕迹不清理**（仅还原临时修改的存量基础商品字段并记录原值），方便用户亲自复核。
5. 若需要页面截图，使用 `pshot` 压缩保存至 `{workspace.evidence_dir}`，绝不在报告或截图中泄露 token/密码/cookie。
6. 禁止 `git commit` / `git push` / 建 MR / 写禅道。

{harness_block}## 任务上下文
- 禅道：{task['item_type']}-{task['zentao_id']} | 项目：{task['project']}
- 仓库：`{repo_path}` | 分支：`{task.get('branch_name', '')}`
- 证据目录：`{workspace.evidence_dir}`

## 已通过的构建与单测报告
{build_md[:2000]}

## 方案中的自测清单
{plan_md[:4500]}

## 输出要求
请把结构化自测报告写入 `{workspace.selftest_report_path}`（并在回复中给出摘要），包含：
- 测试环境（本地服务端口/访问地址/数据库）
- 逐场景「操作 + 证据（traceUUID / 日志关键字 / 核对 SQL 及结果 / 截图路径）」
- 自测数据痕迹清单（库表、ID、是否保留或已还原）
- 未覆盖项及原因
"""


def build_review_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    status_summary: str,
    diff_bundle: str,
    out_of_scope_files: Optional[List[str]] = None,
) -> str:
    zentao_md = workspace.read_text(workspace.zentao_md_path)
    plan_md = workspace.read_text(workspace.plan_path)
    build_md = workspace.read_text(workspace.build_test_report_path)
    harness_block = render_project_harness_block(config, task.get("project", ""))
    oos_list = out_of_scope_files or []
    oos_block = (
        "\n".join(f"- `{f}`" for f in oos_list)
        if oos_list
        else "（程序预检未发现方案提及清单之外的非测试文件改动）"
    )

    return f"""你是用户的独立代码审查与需求验收代理，当前处于【阶段 6：推送前独立代码审查 + 需求覆盖与越界检查（REVIEW）】。

## 强约束（必须遵守）
1. **严格只读**：不得修改任何代码文件、不切分支、不提交、不发布 GitLab 评论。
2. 下面已经附带本次分支完整的文件状态、diff、原始禅道需求、已批准方案以及程序预检出的计划外改动清单；如需确认上下文调用方，可用只读工具查看仓库 `{repo_path}` 内代码。
3. 必须同时完成三项核查：
   - **需求覆盖对照（Drift Check）**：逐条核对原始禅道需求与已批准方案中的每项业务要求/验收点，在diff中确认是否落实；逐条标明 `[已覆盖]`、`[缺失]` 或 `[偏离]`。
   - **改动范围越界核对**：逐个核查下面“程序预检计划外文件”，确属必要联动写明原因，确属无关修改/格式化噪声标 `[越界-阻断]` 或 `[越界-关注]`。
   - **代码工程质量审查**：Java/Spring/MyBatis 正确性（事务边界、并发锁顺序、`@SyncLockable`、NPE、分页语义、tk.mybatis `insertList` null 覆盖默认值、下划线列映射）、SQL 性能与索引、是否把 `.sql` 或临时文件误放进仓库、幂等与回归风险。
4. 只报有确凿代码证据的真实问题，按 `[P0 阻断]`、`[P1 高风险]`、`[P2 建议]` 严格标注分级，每条给出准确文件路径和行号。

{harness_block}## 禅道与方案参考
- 禅道：{task['item_type']}-{task['zentao_id']} | 标题：{task['title']}
- 仓库：`{repo_path}` | 分支：`{task.get('branch_name', '')}`

### 原始需求要点（zentao.md）
{zentao_md[:2500]}

### 已批准方案（plan.md）
{plan_md[:5000]}

### 构建与单测门禁结论
{build_md[:1200]}

### 程序预检：方案未提及的非测试改动文件
{oos_block}

## 本次变更文件状态
```text
{status_summary}
```

## 本次完整代码差异
{diff_bundle}

## 输出要求
请在回复中直接输出完整 Markdown 审查报告（调度台会自动落盘到 `{workspace.review_report_path}`），第一行必须明确给出结论标签之一：`PASS` / `PASS_WITH_NOTES` / `NEEDS_FIX`，并依次包含以下 3 个小节：
1. `## 需求覆盖对照`（逐条标 `[已覆盖]` / `[缺失]` / `[偏离]`）
2. `## 改动范围核对`（核实计划外文件，无关改动标 `[越界-阻断]` 或 `[越界-关注]`）
3. `## 代码审查问题清单`（按 `[P0 阻断]` / `[P1 高风险]` / `[P2 建议]` 列出，无问题则写“无”）
"""


def build_draft_mr_prompt(
    *,
    config: AppConfig,
    task: Dict[str, Any],
    workspace: TaskWorkspace,
    repo_path: Path,
    changed_files: List[Dict[str, str]],
    dry_run_output: str,
) -> str:
    plan_md = workspace.read_text(workspace.plan_path)
    impl_md = workspace.read_text(workspace.implement_report_path)
    build_md = workspace.read_text(workspace.build_test_report_path)
    selftest_md = workspace.read_text(workspace.selftest_report_path)
    review_md = workspace.read_text(workspace.review_report_path)

    tpl_dir = Path(config.paths.templates_dir)
    mr_tpl = ""
    zt_tpl = ""
    if (tpl_dir / "MR描述模板.md").exists():
        mr_tpl = (tpl_dir / "MR描述模板.md").read_text(encoding="utf-8", errors="replace")[:2500]
    zt_name = "禅道Bug备注模板.md" if task.get("item_type") == "bug" else "禅道Task备注模板.md"
    if (tpl_dir / zt_name).exists():
        zt_tpl = (tpl_dir / zt_name).read_text(encoding="utf-8", errors="replace")[:3000]

    files_text = "\n".join(f"- [{f['status']}] {f['path']}" for f in changed_files) or "（工作区无未提交改动）"
    commit_prefix = "fix" if task.get("item_type") == "bug" else "feat"

    return f"""你是用户的 WSL2 研发自动化代理，当前处于【阶段 7：起草提交与 MR/禅道交付包（DRAFT_MR）】。

## 强约束（必须遵守）
1. **严格只读起草**：禁止执行 `git add`、`git commit`、`git push`、`mr-create.sh` 正式提交或写禅道！
2. commit 首行格式：`{commit_prefix}(#{task['zentao_id']}): <简短中文说明>`；MR 标题同 commit 首行，**不要自己加 `Draft:`**。
3. MR 描述验证情况只写真实执行过的结论并指向禅道链接 `{task['zentao_url']}`，完整证据放禅道备注 `【测试】` 段。
4. **禅道备注硬红线**：
   - 使用纯文本（不写 Markdown 表格，不写多余 HTML）；
   - **绝不写入测试库/自测数据的 SQL 语句**（会被漏提巡检机器人误报为待上线 DML）；
   - 必须包含 `【需人工处理】`（要执行的 SQL / 授权 / 配置 / 定时任务，没有写“无”）；
   - `【测试】` 段代码版本写 `{{{{COMMIT}}}}（{{{{BRANCH}}}}）`；截图若有存放在 `{workspace.evidence_dir}` 的小图，单独一行写 `{{{{image:<绝对路径>|<说明>}}}}`；
   - `【MR】` 段保留 `dev：{{{{DEV_MR}}}}` 和 `master Draft：{{{{MASTER_MR}}}}` 占位符；
   - 不出现任何 token、密码、cookie 等敏感值。

## 任务现场
- 禅道：{task['item_type']}-{task['zentao_id']} | 链接：{task['zentao_url']} | 标题：{task['title']}
- 仓库：`{repo_path}` | 分支：`{task.get('branch_name', '')}`
- 变更文件：
{files_text}

## mr-create.sh --dry-run 预检输出
```text
{dry_run_output[:2000]}
```

## 方案 / 实现 / 构建单测 / 自测 / 审查摘要
### 方案
{plan_md[:2000]}

### 实现
{impl_md[:1200]}

### 构建与单测门禁
{build_md[:1500]}

### 自测
{selftest_md[:2000]}

### 审查
{review_md[:1500]}

## 模板参考
### MR 描述模板
{mr_tpl}

### 禅道备注模板
{zt_tpl}

## 输出要求
请只输出一个合法 JSON 对象（可用 ```json 包裹），字段固定为：
{{
  "commit_message": "完整 commit 信息（首行 + 空行 + 正文）",
  "mr_title": "MR 标题（同 commit 首行，不带 Draft:）",
  "mr_description": "完整 MR 描述 Markdown",
  "zentao_note": "完整禅道纯文本备注"
}}
"""
