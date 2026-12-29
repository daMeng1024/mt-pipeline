"""变更业务预期须人工确认。已批准场景允许追加补测，修订后必须重新取证。"""
from __future__ import annotations

import json
import re
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydantic import BaseModel, ConfigDict, Field

from mt_pipeline import requirement_sync, rework
from mt_pipeline.stage_results import current_selftest, pending_selftest
from mt_pipeline.workspace import TaskWorkspace, stamp_markdown_updated_at


class CaseChange(BaseModel):
    """before 用于防止旧页面或历史评审覆盖后来批准的预期。"""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    id: str = Field(pattern=r"^[1-9]\d*\.\d+$")
    before: str = Field(min_length=1)
    title: str = Field(min_length=1, max_length=1500, pattern=r"^[^\r\n]+$")
    reason: str = Field(min_length=1, max_length=600, pattern=r"^[^\r\n]+$")


class MrSuggestion(CaseChange):
    """只读核实的建议和实际写入的 CaseChange 分开，旧报告默认不自动采用。"""
    kind: str = Field(default="decision", pattern="^(coverage|decision)$")
    question: str = Field(default="", max_length=300)
    scenario: str = Field(default="", max_length=1500)

    def can_append(self) -> bool:
        # 自动补充只扩展同一场景的检查步骤。旧断言必须逐字保留，不能用“加严”代替核实。
        prefix = self.before + "；补测："
        return bool(self.kind == "coverage" and self.scenario and not self.question
                    and self.title.startswith(prefix) and self.title[len(prefix):].strip())


def mr_supplements(comments: list[dict], cases: list[dict]) -> dict[str, CaseChange]:
    """以本次选中评论重算。相同预期只取一次，任一来源冲突、过期或未明确要修都不自动写。"""
    current = {c["id"]: c for c in cases}
    picked = {}
    blocked = set()
    for comment in comments:
        triage = comment.get("triage") or {}
        for raw in triage.get("case_changes") or []:
            change = MrSuggestion.model_validate(raw)
            case = current.get(change.id) or {}
            if (triage.get("decision") != "fix" or triage.get("product_question")
                    or not change.can_append() or case.get("title") != change.before
                    or case.get("scenario") != change.scenario
                    or (change.id in picked and picked[change.id].title != change.title)):
                blocked.add(change.id)
                continue
            picked.setdefault(change.id, CaseChange(**change.model_dump(include=set(CaseChange.model_fields))))
    return {key: value for key, value in picked.items() if key not in blocked}


class CaseDecision(BaseModel):
    changes: list[CaseChange] = Field(default_factory=list)
    keep_original: bool = False
    # 仅单测任务必须由人明确选择业务验证方式，不能自行升级为自动联调。
    selftest_mode: str | None = Field(default=None, pattern="^(auto_local|manual_local)$")


def proposals(report: str) -> list[dict]:
    """未输出建议的旧引擎继续按原审批清单执行。"""
    # 多轮追加的报告不能重复提取上一轮已处理的建议。
    sections = re.split(r"(?m)^IMPL_STATUS:.*$", report)
    blocks = re.findall(r"(?m)^CASE_CHANGES:[ \t]*(.*)$", sections[-2] if len(sections) > 1 else report)
    if not blocks:
        return []
    try:
        raw = json.loads(blocks[-1])
        if isinstance(raw, list):
            return [CaseChange.model_validate(item).model_dump() for item in raw]
    except ValueError:
        pass
    raise ValueError("实施报告 CASE_CHANGES 格式错误，请核实验收变更后重新提交")


def _annotate(text: str, cases: list[dict]) -> str:
    """正文可能有多种自然语言表述，顶部集中标明生效版本，不猜测替换无关段落。"""
    text = re.sub(r"(?ms)^<!-- cases:start -->.*?^<!-- cases:end -->\n*", "", text)
    block = ["<!-- cases:start -->", "> **当前验收口径（覆盖下文同场景旧描述）**"]
    block.extend(f"> - {c['id']} {c['scenario']}：{c['title']}" for c in cases)
    block.append("<!-- cases:end -->")
    lines = text.splitlines(keepends=True)
    pos = 1 if lines and lines[0].startswith("# ") else 0
    head = lines[0].rstrip() + "\n\n" if pos else ""
    return stamp_markdown_updated_at(head + "\n".join(block) + "\n\n" + "".join(lines[pos:]).lstrip())


def _replace(path: Path, content: str) -> None:
    """同目录替换，避免读者在切换版本时读到半份文档。"""
    with NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as tmp:
        try:
            tmp.write(content)
            tmp.close()
            Path(tmp.name).replace(path)
        finally:
            Path(tmp.name).unlink(missing_ok=True)


def apply_changes(runner, task: dict, changes: list[CaseChange], source: str, *, resume: bool = False) -> None:
    """只允许修改已有预期。历史任务仅在旧证据与当前工作树完全匹配时定向续测。"""
    db, tid = runner.db, task["id"]
    extra = task.get("extra_context") or {}
    if not task.get("workspace_dir"):
        raise ValueError("任务缺少方案工作区，无法同步验收标准")
    ws = TaskWorkspace(runner.config.paths.agent_workspace_root, task["workspace_dir"])
    gate = current_selftest(task, ws)
    cases = [dict(c) for c in extra.get("validation_cases", [])]
    by_id = {c["id"]: c for c in cases}
    ids = {c.id for c in changes}
    if not ids or len(ids) != len(changes):
        raise ValueError("请选择要修订的验收项，同一编号只能提交一个预期")
    plan, req = ws.plan_path, ws.requirement_path
    originals = {p: ws.read_text(p) for p in (plan, req)}
    rows = {}
    planned = {c["id"]: c for c in rework.plan_cases(originals[plan], rows=rows)}
    lines = originals[plan].splitlines(keepends=True)
    for change in changes:
        case = by_id.get(change.id)
        if not case or case["title"] != change.before or change.before == change.title:
            raise ValueError(f"{change.id} 不存在、预期已变化或未填写新预期，请刷新核对")
        if change.id in planned:
            if planned[change.id]["title"] != change.before or planned[change.id]["scenario"] != case["scenario"]:
                raise ValueError(f"方案中 {change.id} 已变化，请先核对原文")
            scenario, title = (v.replace("|", r"\|") for v in (case["scenario"], change.title))
            lines[rows[change.id]] = f"| {change.id} | {scenario} | {title} |\n"
        case.update(title=change.title, revised=True)
    revised = [c for c in cases if c.get("revised")]
    docs = {plan: _annotate("".join(lines), revised), req: _annotate(originals[req], revised)}
    if any(c["title"] != by_id[c["id"]]["title"] for c in rework.plan_cases(docs[plan]) if c["id"] in ids):
        raise ValueError("新预期无法安全写入方案表格")
    from mt_pipeline import openspec_flow
    spec_meta = None
    if openspec_flow.enabled(task):
        openspec_flow.approved(task, ws)
        draft = openspec_flow.read(task, ws)
        if not ids <= {s.id for s in draft.scenarios}:
            raise ValueError("只能修订已批准的 OpenSpec 场景")
        for scenario in draft.scenarios:
            if scenario.id in ids:
                scenario.then = by_id[scenario.id]["title"]
        draft.design = _annotate(draft.design, revised)
        draft.requirement = _annotate(draft.requirement, revised)
        draft.reply = "修订验收预期 " + "、".join(sorted(ids))
        spec_meta, docs = openspec_flow.prepare(
            task, ws, draft, openspec_flow.current(task)["baseline"],
            feedback="\n".join(f"{c.id} {c.before} → {c.title}（{c.reason}）" for c in changes),
        )
    before = rework.snapshot(task, runner.config.git.ignored_untracked, originals[plan]) if resume else None
    after = rework.snapshot(task, runner.config.git.ignored_untracked, docs[plan]) if before else None
    if resume and (not before or not after or before.fingerprint != gate.get("fingerprint")
                   or before.heads != after.heads or before.files != after.files):
        raise ValueError("当前代码或方案与上次自测不一致，不能沿用原证据，请先重新构建验证")
    required = sorted(ids.union(gate.get("failed_ids", []), extra.get("revision_required", [])))
    policy = dict(extra.get("retest") or {})
    updated_gate = pending_selftest(gate)
    if resume:
        # 仅方案发生了人工确认的变化。续测时按新标题重置变更项，已有失败仍需实测通过。
        updated_gate.update(status="blocked", fingerprint=after.fingerprint, detail="验收已修订，等待补测")
        # 原范围中的漏项也要被续测逻辑补回，进度丢失时不可只测修订项就交付。
        subset = policy.get("ids") or []
        policy.update(ids=sorted(set(subset).union(required, gate.get("key_skipped", []))) if subset else [],
                      reason="人工修订验收标准，保留未变化项的有效证据", fingerprint=after.fingerprint)
    else:
        policy.pop("review", None)
        policy.update(scope="full", ids=[], reason="验收标准已修订，重新验证")
    def save(ctx):
        if ctx.get("validation_cases") != extra.get("validation_cases"):
            raise ValueError("验收清单已更新，请刷新后重试")
        ctx.update(validation_cases=cases, revision_required=required, selftest_gate=updated_gate,
                   retest=policy, accepted_skips=[k for k in ctx.get("accepted_skips", []) if k not in ids])
        ctx.pop("pending_case_changes", None)

    if spec_meta:
        openspec_flow.publish(db, task, ws, spec_meta, docs, update=save)
    else:
        written = []
        try:
            for path, text in docs.items():
                if ws.read_text(path) != originals[path]:
                    raise ValueError(f"{path.name} 已更新，请刷新核对")
                _replace(path, text)
                written.append(path)
            db.mutate_extra_context(tid, save)
        except Exception:
            for path in written:
                if originals[path]:
                    _replace(path, originals[path])
                else:
                    path.unlink(missing_ok=True)
            raise
    info = requirement_sync.status(db, tid, originals[plan])
    if not info["pending"]:
        db.add_event(tid, "REQUIREMENT_SYNC_DONE", "验收修订同步至需求解读与方案", {
            "synced": requirement_sync.version(docs[plan], info["instructions"]),
            "instructions": info["instructions"], "diff": requirement_sync.changes(originals[req], docs[req])})
    db.add_event(tid, "CASE_REVISED", f"{source}确认修订验收项 {'、'.join(sorted(ids))}，须重新验证",
                 {"source": source, "changes": [c.model_dump() for c in changes]})
