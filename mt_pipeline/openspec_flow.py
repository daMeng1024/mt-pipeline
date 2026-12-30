"""OpenSpec 单仓模式。模型只返回结构化内容，程序校验、保存版本和生成 Pipeline 阅读稿。"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mt_pipeline import code_baseline, requirement_sync, rework, spec_library
from mt_pipeline.openspec_offline import cli_version, convert


def enabled(task: dict) -> bool:
    return (task.get("extra_context") or {}).get("planning_mode") == "openspec"


def current(task: dict) -> dict:
    return (task.get("extra_context") or {}).get("openspec") or {}


class Scenario(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    id: str = Field(pattern=r"^[1-9]\d*\.\d+$")
    key: bool = Field(strict=True)
    name: str = Field(min_length=1, max_length=180)
    when: str = Field(min_length=1, max_length=800)
    then: str = Field(min_length=1, max_length=1500)
    replaces: str = ""  # 唯一允许替换的旧条款引用，不能按任务内的 1.1 猜测。


class Draft(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    project: str
    capability: str = ""  # 跨任务稳定的业务模块名。旧格式缺失时按任务隔离。
    reply: str = Field(min_length=1)
    requirement: str = Field(min_length=1)
    design: str = Field(min_length=1)
    scenarios: list[Scenario] = Field(min_length=1)
    tasks: list[str] = Field(min_length=1)


def parse(text: str) -> Draft:
    """格式不符时保留上一版，禁止用报错文本或不完整 Markdown 覆盖已校验稿。"""
    match = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", text.strip(), re.S)
    try:
        return Draft.model_validate_json(match[1] if match else text.strip())
    except ValidationError as exc:
        err = exc.errors(include_input=False)[0]
        raise ValueError(f"OpenSpec 返回格式不完整，请重试分析：{err['loc']} {err['type']}") from None


def mock(project: str) -> str:
    return Draft(project=project, capability="order-submission", reply="已合并需求和方案。", requirement=(
        "# 需求解读\n用户发起操作并查看处理结果。\n```mermaid\nflowchart TD\nA --> B\n```"),
        design="# 实施方案\n修改 `Foo.java`，保留原入口。\n## 5. 待确认项\n无",
        scenarios=[Scenario(id="1.1", key=True, name="主流程", when="用户提交", then="操作成功")],
        tasks=["修改入口并验证 1.1"]).model_dump_json()


def prompt(base: str, task: dict, previous: str) -> str:
    """一次调用产出需求、设计、验收和步骤，避免先生成一份方案再转写。"""
    context = base.rsplit("\n## 输出要求\n", 1)[0]
    return context + """
## OpenSpec 输出契约（替代原方案格式）
本轮将需求解读和方案合并，严格只读，不调用 OpenSpec、不写文件。只返回一个合法 JSON 对象，不要额外解释。
样例仅说明结构，实际内容按任务填写，换行用 JSON 转义：
""" + mock(task["project"]) + """
requirement 是独立的大白话需求解读 Markdown，须含业务影响和一幅 mermaid flowchart TD 流程图。
design 是完整的实施方案 Markdown。开头三句摘要，保留已拍板决策、文件路径及行号、依据、风险、
最小改动、手工配置、测试前置条件、验证方法和外部操作范围，必要时单独一行写「⚠️ 涉及外部 API：范围」。
以「### 5.1 技术/研发待确认」「### 5.2 业务/需求待确认（问产品）」分开列出问题，无则写无。
只能修改当前一个项目。不要输出 TARGET_PROJECTS、验收表或开发清单，程序自动生成。
scenarios 每项 name、when、then 均为单行，名称唯一，1.1 必须是关键主流程。覆盖异常和边界，明确实际可检验预期。
tasks 是单行开发步骤字符串数组，写明对应验收编号，不加复选框。步骤和验收不得混为一谈。
capability 必填，使用稳定的业务模块英文短名，如 temu-purchase-orders，优先复用相关历史模块名，不能使用任务号。
仅当本次需求明确改变同一模块的旧条款时，给对应场景的 replaces 填入下方完整引用并说明理由。
替换多场景条款时须逐一保留原场景名称，每项都填同一引用。新增场景的 replaces 留空，历史回归须保留原条件和预期。
改稿时只修改本轮明确要求的部分，保留全部旧编号及其含义，新增使用新编号。reply 简述结论和变动。
""" + ("\n当前有效规格，改稿须保留未涉及内容：\n" + previous if previous else "")


def head(repo: Path) -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True, timeout=10).strip()


def _digest(root: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ValueError("规格目录不能包含链接")
        if path.is_file():
            digest.update(str(path.relative_to(root)).encode() + b"\0")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def read(task: dict, ws, *, views: bool = True) -> Draft:
    """批准、改稿和编码前均校验原始版本及阅读稿，防止绕过版本审批。"""
    meta = current(task)
    key = meta.get("version", "")
    root = ws.dir / "versions" / key
    if (not re.fullmatch(r"v\d+-[0-9a-f]{12}", key) or root.resolve() != ws.dir.resolve() / "versions" / key
            or not root.is_dir() or _digest(root) != meta.get("digest")):
        raise ValueError("OpenSpec 有效版本缺失或已变化，请重新分析")
    for path in ((ws.plan_path, ws.requirement_path, ws.zentao_md_path) if views else ()):
        if path.is_symlink() or ws.read_text(path) != (root / path.name).read_text(encoding="utf-8"):
            raise ValueError("OpenSpec 阅读稿与规格不一致，请重新分析，不能直接编辑阅读稿")
    draft = parse((root / "source.json").read_text(encoding="utf-8"))
    if draft.project != task["project"] or task["extra_context"].get("target_projects") != [draft.project]:
        raise ValueError("OpenSpec 当前项目与规格不一致，请重新分析")
    return draft


def prepare(task: dict, ws, draft: Draft, baseline: str, *, feedback: str = "",
            refs: list[dict] | None = None) -> tuple[dict, dict[Path, str]]:
    """只在任务实例的临时目录写新稿。通过 CLI 和 Pipeline 双向核验后才生成不可变版本。"""
    prev = current(task)
    if draft.project != task["project"] or not requirement_sync.complete(draft.requirement):
        raise ValueError("OpenSpec 只支持当前单仓，且需求解读须含完整业务流程图")
    if re.search(r"(?im)^\s*TARGET_PROJECTS\s*:", draft.design) or rework.plan_cases(draft.design):
        raise ValueError("请勿在设计正文重复生成仓库声明或验收表")
    ids = [c.id for c in draft.scenarios]
    if not set(prev.get("ids", [])) <= set(ids):
        raise ValueError("OpenSpec 改稿遗漏历史验收编号，请保留原场景")
    # 编码后的单项验收修订沿用批准时的引用，不能顺带吸收其他任务的更新。
    if refs is None and prev.get("module"):
        saved = ws.dir / "versions" / prev["version"] / "library.json"
        prior = json.loads(saved.read_text(encoding="utf-8"))
        refs = prior["refs"]
    else:
        prior = None
    info, summary = spec_library.change_plan(ws, task, draft, refs or [])
    if prior and prior != info:
        raise ValueError("长期规格已变化，单项修订不能覆盖其他任务，请重新分析")
    mapping, blocks = [], ["## ADDED Requirements"]
    for c in draft.scenarios:
        if any(len(v.splitlines()) != 1 for v in (c.name, c.when, c.then)):
            raise ValueError("场景名、条件和预期必须各占一行")
        mapping.append(dict(id=c.id, name=c.name, key=c.key))
        blocks.append(f"### Requirement: {c.id} {c.name}\n系统 SHALL 在{c.when}时满足以下预期。\n\n"
                      f"#### Scenario: {c.name}\n- **WHEN** {c.when}\n- **THEN** {c.then}")
    if any(not t.strip() or len(t.splitlines()) != 1 for t in draft.tasks):
        raise ValueError("开发步骤必须是非空单行文本")
    if any(not any(re.search(rf"(?<![\d.]){re.escape(i)}(?![\d.])", t) for i in ids) for t in draft.tasks):
        raise ValueError("每个开发步骤都需注明关联的验收编号")
    steps = [f"1.{i} {s.strip()}" for i, s in enumerate(draft.tasks, 1)]
    tasks = "## 1. 开发与验证\n\n" + "".join(f"- [ ] {s}\n" for s in steps)
    versions = ws.dir / "versions"
    if versions.is_symlink():
        raise ValueError("规格版本目录不能是链接")
    versions.mkdir(exist_ok=True)
    number = prev.get("number", 0) + 1
    version = f"v{number}-{uuid4().hex[:12]}"
    name = f"mt-{task['id']}"
    with TemporaryDirectory(dir=versions) as temp:
        root = Path(temp)
        change = root / "openspec/changes" / name
        (change / "specs/business").mkdir(parents=True)
        (root / "openspec/specs").mkdir()
        files = {".openspec.yaml": "schema: spec-driven\n", "proposal.md": draft.requirement,
                 "design.md": draft.design, "specs/business/spec.md": "\n\n".join(blocks) + "\n",
                 "tasks.md": tasks}
        for path, text in files.items():
            (change / path).write_text(text, encoding="utf-8")
        try:
            result = convert(change, mapping, generated=True)
        except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"OpenSpec 校验失败，旧版保留。请检查 CLI 与规格：{exc}") from exc
        if [t["description"] for t in result["tasks"]] != steps or any(t["done"] for t in result["tasks"]):
            raise ValueError("OpenSpec 开发步骤回读不符")
        plan = f"{draft.design}\n\n{result['plan']}\n## 开发步骤\n\n{tasks}{summary}\nTARGET_PROJECTS: {draft.project}\n"
        if rework.plan_cases(plan) != result["cases"] or len(plan) > 12000:
            raise ValueError("方案验收表回读不符或超过编码上下文上限，请精简后重试")
        docs = {ws.plan_path: plan, ws.requirement_path: draft.requirement + "\n"}
        for dest, text in docs.items():
            (root / dest.name).write_text(text, encoding="utf-8")
        (root / "feedback.md").write_text(feedback, encoding="utf-8")
        (root / "library.json").write_text(json.dumps(info, ensure_ascii=False, indent=2), encoding="utf-8")
        (root / "source.json").write_text(draft.model_dump_json(indent=2), encoding="utf-8")
        (root / "zentao.md").write_text(ws.read_text(ws.zentao_md_path), encoding="utf-8")
        meta = dict(version=version, number=number, digest=_digest(root), baseline=baseline,
                    module=info["module"], references=[r["ref"] for r in info["refs"]],
                    ids=ids, steps=len(steps), cli=result["cli"], path=f"versions/{version}/openspec/changes/{name}")
        root.rename(versions / version)
    return meta, docs


def publish(db, task, ws, meta, docs, *, update=None) -> None:
    """先校验旧版再切换。数据库记录是生效依据，孤立的版本目录不会被自动选用。"""
    from mt_pipeline.case_revision import _replace
    old = current(task)
    originals = {p: ws.read_text(p) for p in docs}

    def save(ctx):
        if ctx.get("openspec", {}) != old:
            raise ValueError("OpenSpec 版本已变化，请刷新")
        if update:
            update(ctx)
            ctx["approved_spec"] = meta["version"]
        else:
            ctx.pop("approved_spec", None)
        ctx["openspec"] = meta
        ctx.pop("delivered_spec", None)
        ctx.pop("spec_archive", None)
        ctx.pop("spec_qa_session", None)
        ctx.pop("spec_qa_engine", None)
        ctx.pop("spec_pending_feedback", None)

    written = []
    try:
        for path, text in docs.items():
            if path.is_symlink() or ws.read_text(path) != originals[path]:
                raise ValueError("阅读稿已变化，请重新分析")
            _replace(path, text)
            written.append(path)
        db.mutate_extra_context(task["id"], save)
    except Exception:
        for path in written:
            if originals[path]:
                _replace(path, originals[path])
            else:
                path.unlink(missing_ok=True)
        raise


def apply_review(runner, task, ws, revision: dict, reply: str) -> str:
    """自动裁决仅能修订当前未批准稿。沿用原始引用，禁止替用户决定替换历史规格。"""
    from mt_pipeline.gates import snapshot_dirty_fingerprint

    meta = current(task)
    old = read(task, ws)
    if not isinstance(revision, dict) or revision.keys() - {"requirement", "design", "scenarios", "tasks"}:
        raise ValueError("复核修订只能包含需求、设计、验收和开发步骤")
    draft = parse(json.dumps({**old.model_dump(), **revision}, ensure_ascii=False))
    if "design" in revision and "#" not in draft.design:
        raise ValueError("复核须返回完整的 Markdown 设计")
    if draft == old:
        raise ValueError("声称已采纳，但规格内容没有变化")
    previous = {case.id: case for case in old.scenarios}
    for case in draft.scenarios:
        prior = previous.get(case.id)
        if case.replaces != (prior.replaces if prior else "") or (prior and prior.key and not case.key):
            raise ValueError("自动复核不能调整历史替换关系或降低关键场景等级")
    draft.reply = reply or "已按复核结论修订方案。"
    repo = Path(task["repo_path"])
    spec_library.check_base(ws, task)
    updated, docs = prepare(task, ws, draft, meta["baseline"], feedback="方案复核自动修订")
    # 校验期间可能有新回复、任务中止或参考仓变动，发布前重新核对。
    latest = runner.db.get_task(task["id"])
    extra = latest["extra_context"]
    cancel = runner._get_cancel_event(task["id"])
    if (current(latest) != meta or latest["status"] != "ANALYZING" or extra.get("approved_spec")
            or extra.get("spec_pending_feedback") or (cancel and cancel.is_set())
            or (runner.db.get_latest_inquiry(task["id"]) or {}).get("pending_replies")):
        raise ValueError("任务状态、版本或待处理回复已变化，未应用复核修订")
    read(latest, ws)
    spec_library.check_base(ws, latest)
    if head(repo) != meta["baseline"] or snapshot_dirty_fingerprint(repo, runner.config.git.ignored_untracked):
        raise ValueError("参考仓基线或工作区已变化，未应用复核修订")
    publish(runner.db, latest, ws, updated, docs)
    return updated["version"]


def _slot_of(db, repo: Path) -> dict:
    """任务所用仓库在仓库池里的记录，用来取主干名和锁。"""
    return next((s for s in db.list_repo_slots() if s.get("path") and Path(s["path"]).resolve() == repo.resolve()), {})


def analyze(runner, task, feedback: str, resume: bool, *, question: bool = False) -> None:
    """出方案前先把参考仓更新到最新。编码从最新主干切分支，用旧代码出的方案很可能作废。"""
    repo = Path(task["repo_path"])
    slot = _slot_of(runner.db, repo)
    # 追问不出新版，仓库被别的任务锁定时可能即将切分支，都不更新。
    update = (not question and slot.get("lock_task_id") in (None, task["id"])
              and not task["extra_context"].get("skip_git_fetch"))
    with runner.reference_repos.reading(
        repo, slot, update=update, ignored=runner.config.git.ignored_untracked
    ) as note:
        if note:
            runner.db.add_event(task["id"], "REFERENCE_REPO_SYNC", note)
        _analyze(runner, task, feedback, resume, question=question)


def _keep_partial_answer(db, tid: int, engine: str, result) -> None:
    """追问没答完时保留中途记录和会话，用户能看到已查到的内容，也能接着问。本次仍算失败。"""
    db.add_message(tid, stage="analyze", role="assistant", session_id=result.session_id, content=(
        f"⚠️ **这次没答完**（{result.error_summary}）。下面是中途记录，不是最终结论。"
        "可以接着问「不再查新内容，按已查到的直接给结论」。\n\n---\n\n" + result.partial_text))
    if result.session_id:
        db.mutate_extra_context(tid, lambda ctx: ctx.update(spec_qa_session=result.session_id, spec_qa_engine=engine))


def _analyze(runner, task, feedback: str, resume: bool, *, question: bool = False) -> None:
    """问答与方案作者使用不同会话。只有完整、通过验证的改稿才替换当前版本。"""
    from mt_pipeline import plan_review
    from mt_pipeline.prompts import build_analyze_prompt
    from mt_pipeline.gates import snapshot_dirty_fingerprint

    db, tid = runner.db, task["id"]
    db.update_task(tid, status="ANALYZING", current_stage="analyze", error_message="")
    runner._publish_state(tid)
    ws = runner._load_workspace(task)
    repo = Path(task["repo_path"])
    cfg = runner.resolve_stage_engine(task, "analyze")
    if cfg.engine not in ("codex", "mock"):
        raise ValueError("OpenSpec 分析请选 Codex，其他引擎尚未验证只读隔离")
    cfg.readonly = True
    # 分析固定为只读，避免带入其他引擎的 CLI 参数或覆盖沙箱设置。
    cfg.extra_args = []
    extra = task["extra_context"]
    if extra.get("target_projects") != [task["project"]]:
        raise ValueError("OpenSpec 暂只支持单仓，请核对目标项目")
    previous = current(task)
    old_plan = ws.read_text(ws.plan_path)
    before = head(repo)
    dirty = snapshot_dirty_fingerprint(repo, runner.config.git.ignored_untracked)
    if dirty:
        raise ValueError("OpenSpec 需要干净的参考仓，请先核对仓库池")
    source = ws.read_text(ws.zentao_md_path)
    prior = ""
    if question:
        read(task, ws)
        sid = extra.get("spec_qa_session") if resume and extra.get("spec_qa_engine") == cfg.engine else None
        request = ("只读问答，只回答下面的问题，不修改方案或文件，不输出完整方案。\n"
                   f"本次最长 {cfg.timeout_sec // 60} 分钟，超时会被终止。不要等待或轮询新数据出现，"
                   "现有数据不够就直接说明还差什么。每查清一个问题，先写出结论再查下一个。\n"
                   + ("" if sid else f"当前方案：\n{old_plan}\n") + f"问题：{feedback}")
    else:
        try:
            cli_version(ws.dir)  # 先检查本机依赖，避免用完模型额度才发现无法发布。
        except (OSError, subprocess.SubprocessError) as exc:
            raise ValueError("OpenSpec CLI 不可用，请检查服务的 openspec 与 Node 路径") from exc
        sid = runner._resolve_reusable_session_id(
            tid, stage="analyze", target_engine=cfg.engine,
            raw_sid=(task.get("session_map") or {}).get("analyze") if resume and previous else None)
        pending = extra.get("spec_pending_feedback")
        if pending and pending != feedback:
            feedback = pending + "\n" + feedback
        try:
            prior = read(task, ws, views=False).model_dump_json() if previous else ""
        except ValueError:
            if resume:
                raise ValueError("原规格已变化，请点「新会话重分析」按原始需求重建") from None
            prior = ""
            feedback += "\n请按原始需求重建规格，保留这些验收编号：" + "、".join(previous["ids"])
        base = build_analyze_prompt(config=runner.config, task=task, workspace=ws, repo_path=repo,
                                    feedback=feedback)
        refs = spec_library.search(ws.root, task["project"], f"{task['title']}\n{feedback}\n{source}")
        request = prompt(base, task, prior) + spec_library.context(refs)
        if previous:
            try:
                changed = code_baseline.plan_drift(repo, previous["baseline"], before, old_plan)
            except ValueError:
                changed = []
            if changed:
                request += "\n\n上一版之后这些文件有新提交，请重新核实相关结论和行号：" + "、".join(changed[:20]) + "\n"
    if feedback:
        db.add_message(tid, stage="analyze", role="user", content=feedback, session_id=sid or "")
    stage = "spec_question" if question else "analyze"
    run_id, result = runner._execute_ai_step(
        task_id=tid, stage=stage, eng_cfg=cfg, prompt=request, repo_path=repo,
        task=task, workspace=ws, resume_session_id=sid)
    text = result.output_text.strip()
    if question and result.partial_text:
        _keep_partial_answer(db, tid, cfg.engine, result)
    runner._assert_ai_stage_ok(stage=stage, run_id=run_id, result=result, report_text=text)
    try:
        if head(repo) != before or snapshot_dirty_fingerprint(repo, runner.config.git.ignored_untracked):
            raise ValueError("只读阶段仓库发生变化，已停止发布")
        if ws.read_text(ws.zentao_md_path) != source:
            raise ValueError("分析期间禅道输入已变更，请重新分析")
        if previous and (question or prior):
            read(task, ws, views=question)
        if question:
            db.add_message(tid, stage="analyze", role="assistant", content=text, session_id=result.session_id)
            db.mutate_extra_context(tid, lambda ctx: ctx.update(spec_qa_session=result.session_id, spec_qa_engine=cfg.engine))
            summary = "已回答问题，未修改规格"
        else:
            draft = parse(text)
            if not draft.capability or re.fullmatch(r"(task|bug)-\d+", draft.capability):
                raise ValueError("请提供稳定的业务模块名 capability，不要使用任务号")
            meta, docs = prepare(task, ws, draft, before, feedback=feedback, refs=refs)
            publish(db, task, ws, meta, docs)
            summary = f"OpenSpec 第 {meta['number']} 版，{len(meta['ids'])} 个验收场景"
    except Exception as exc:
        db.finish_step_run(run_id, status="FAILED", exit_code=1, summary=str(exc)[:300],
                           cost_usd=result.cost_usd, duration_ms=result.duration_ms)
        raise
    db.finish_step_run(run_id, status="SUCCESS", exit_code=0, summary=summary,
                       command=result.command_display, session_id=result.session_id,
                       cost_usd=result.cost_usd, duration_ms=result.duration_ms)
    if question:
        db.update_task(tid, status="WAIT_PLAN_APPROVAL", current_stage="analyze")
        runner._publish_state(tid)
        return
    task = db.get_task(tid)
    review = None
    if runner.config.plan_review.auto and not previous:
        review = plan_review.run_plan_review(runner, task, ws, repo, author_cfg=cfg,
                                             session_id=result.session_id, trigger="auto")
    runner._finish_plan_stage(tid, ws, eng_cfg=cfg, prev_plan=old_plan, source="OpenSpec",
                              chat_reply=draft.reply, session_id=result.session_id,
                              is_revision=bool(previous), review=review)


def approve(db, task, ws, request) -> None:
    """在写入审批选项之前拒绝旧页、待处理回复、直接改稿和变更仓库。"""
    meta = current(task)
    if (task["status"] != "WAIT_PLAN_APPROVAL" or not meta
            or request.spec_version != meta["version"] or task["extra_context"].get("approved_spec")):
        raise ValueError("OpenSpec 版本已变更或不在待批阶段，请刷新后核对")
    if request.preferred_slots and set(request.preferred_slots) - {task["project"]}:
        raise ValueError("只能指定当前项目的仓库槽位")
    if request.extra_instructions.strip() or request.images:
        raise ValueError("请把补充要求带入「更新方案」后再批准")
    if request.target_projects is not None and request.target_projects != [task["project"]]:
        raise ValueError("请按规格确定的单一项目批准")
    if task["extra_context"].get("spec_pending_feedback") or (db.get_latest_inquiry(task["id"]) or {}).get("pending_replies"):
        raise ValueError("仍有未处理的产品回复，请先带入方案")
    read(task, ws)
    spec_library.check_base(ws, task)
    if request.plan_content is not None and request.plan_content != ws.read_text(ws.plan_path):
        raise ValueError("OpenSpec 阅读稿不可直接修改，请使用「更新方案」")
    if not task["extra_context"].get("skip_git_fetch"):
        repo = Path(task["repo_path"])
        code_baseline.check_upstream(repo, str(_slot_of(db, repo).get("base_branch") or "master"),
                                     meta["baseline"], ws.read_text(ws.plan_path))


def approved(task, ws, *, check_head: bool = False) -> str:
    """编码和重跑都要持有当前审批，避免未审批的新版直接进入编码。

    首次编码前核对编码仓。只有方案涉及的文件变了才拦截，其他新提交放行并返回说明。
    """
    meta = current(task)
    if not meta or task["extra_context"].get("approved_spec") != meta["version"]:
        raise ValueError("请在网页核对并批准当前 OpenSpec 版本")
    read(task, ws)
    if check_head:
        spec_library.check_base(ws, task)
    cases = rework.plan_cases(ws.read_text(ws.plan_path))
    bound = task["extra_context"].get("validation_cases", [])
    if any(not any(all(row.get(k) == v for k, v in case.items()) for row in bound) for case in cases):
        raise ValueError("验收清单与已批 OpenSpec 规格不一致，请重新核对")
    repo = Path(task["repo_path"])
    if not check_head or head(repo) == meta["baseline"]:
        return ""
    if files := code_baseline.plan_drift(repo, meta["baseline"], "HEAD", ws.read_text(ws.plan_path)):
        raise ValueError(code_baseline.drift_error(files))
    return "分析后主干有新提交，未改动方案涉及的文件，继续编码"
