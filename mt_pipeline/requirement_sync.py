"""以最近一次成功联动的方案为基准，复用任务事件保存版本和逐次变更。"""

from __future__ import annotations

import difflib
import hashlib
import re

from mt_pipeline.db import Database
from mt_pipeline.workspace import TaskWorkspace


STATE_EVENTS = (
    "REQUIREMENT_SYNC_BASE", "REQUIREMENT_SYNC_STARTED",
    "REQUIREMENT_SYNC_DONE", "REQUIREMENT_SYNC_FAILED",
)
HISTORY_EVENTS = STATE_EVENTS + ("PLAN_CHANGED", "REQUIREMENT_EDITED", "REQUIREMENT_SYNC_SKIPPED")


def body(text: str) -> str:
    return re.sub(r"(?m)^> 更新时间：[^\n]*\n(?:\n)?", "", text.replace("\r\n", "\n"), count=1).strip()


def version(plan: str, notes: str = "") -> str:
    return hashlib.sha256((body(plan) + "\0" + notes.strip()).encode()).hexdigest()


def changes(old: str, new: str) -> str:
    return "\n".join(difflib.unified_diff(
        body(old).splitlines(), body(new).splitlines(), "变更前", "变更后", lineterm="", n=2
    ))


def complete(text: str) -> bool:
    diagram = re.search(
        r"(?ims)^```mermaid\s*\n\s*(?:flowchart|graph)\s+(?:TD|TB|LR|RL|BT)\b(.+?)^```\s*$", text
    )
    return bool(diagram and "--" in diagram[1] and any(
        line.strip() and not line.startswith(("#", ">"))
        for line in text[:diagram.start()].splitlines()
    ))


def status(db: Database, tid: int, plan: str, *, notes: str | None = None) -> dict:
    last = db.list_events(tid, limit=1, types=STATE_EVENTS)
    previous = last[0]["payload"] if last else {}
    if notes is None:
        notes = previous.get("instructions", "")
    if last:
        synced = previous["synced"]
    else:
        # 旧单没有版本记录。初版沿用现有解读，后续方案轮次需要补同步。
        analyses = [r for r in db.list_step_runs(tid)
                    if r["stage"] == "analyze" and r["status"] == "SUCCESS"]
        synced = version(plan) if len(analyses) <= 1 else ""
    target = version(plan, notes)
    pending = bool(body(plan)) and target != synced
    return {
        "pending": pending, "synced": synced, "target": target, "instructions": notes,
        "plan_hash": version(plan),
        "failed": bool(pending and last and last[0]["event_type"] == "REQUIREMENT_SYNC_FAILED"),
    }


def record_plan(db: Database, tid: int, old: str, new: str, source: str) -> None:
    if not db.list_events(tid, limit=1, types=STATE_EVENTS):
        initial = old if body(old) else new
        # 首版方案刚由需求解读生成，出稿和复核改稿算同一版。
        baseline = status(db, tid, initial)["synced"] if body(old) else version(new)
        db.add_event(tid, "REQUIREMENT_SYNC_BASE", "已记录初始方案版本，用于后续联动检查",
                     {"synced": baseline})
    diff = changes(old, new)
    if body(old) and diff:
        db.add_event(tid, "PLAN_CHANGED", f"{source}修改了方案，批准时将检查解读和流程图",
                     {"diff": diff, "before": version(old), "after": version(new)})


def save_plan(db: Database, tid: int, ws: TaskWorkspace, content: str, source: str) -> None:
    old = ws.read_text(ws.plan_path)
    if body(old) != body(content):
        ws.write_text(ws.plan_path, content)
        record_plan(db, tid, old, content, source)


def sync_requirement(tid: int, *, runner, automatic: bool, notes: str | None = None,
                     draft: str | None = None, expected: str = "") -> None:
    db = runner.db
    task = db.get_task(tid)
    if not task or not task.get("workspace_dir"):
        return
    ws = TaskWorkspace(runner.config.paths.agent_workspace_root, task["workspace_dir"])
    source = "批准方案后自动" if automatic else "手动"
    plan = ws.read_text(ws.plan_path)
    if expected and expected != version(plan):
        db.add_event(tid, "REQUIREMENT_SYNC_SKIPPED", "方案已变化，已取消本次同步，请刷新后重试")
        return
    if draft is not None:
        save_plan(db, tid, ws, draft, "手动同步前")
        plan = ws.read_text(ws.plan_path)
    info = status(db, tid, plan, notes=notes)
    if not info["pending"]:
        db.add_event(tid, "REQUIREMENT_SYNC_SKIPPED", f"{source}检查，方案无待同步变更")
        return

    payload = {key: info[key] for key in ("synced", "target", "instructions")}
    payload["source"] = source
    original = ws.read_text(ws.requirement_path)
    db.add_event(tid, "REQUIREMENT_SYNC_STARTED", f"{source}同步需求解读和流程图", payload)
    feedback = f"""请根据以下最新方案同步更新需求解读和 Mermaid 业务流程图，完整输出两项。
仅吸收已明确的业务调整，保留不受影响的原文与人工纠偏。未拍板的提问或技术实现细节不作为业务规则。
本轮以最新方案与批准时的补充为准，若只有技术变化，可保留原业务内容。只返回 Markdown，不直接写文件。
## 最新方案
{plan}
## 批准时的补充要求
{info['instructions'] or '无'}"""
    try:
        runner._stage_clarify(tid, feedback=feedback, syncing=True)
        updated = ws.read_text(ws.requirement_path)
        db.add_event(tid, "REQUIREMENT_SYNC_DONE", f"{source}同步完成，已生成需求解读和流程图",
                     {**payload, "synced": info["target"], "diff": changes(original, updated)})
    except Exception as exc:
        if ws.read_text(ws.requirement_path) != original:
            if original:
                ws.write_text(ws.requirement_path, original, stamp_updated_at=False)
            else:
                ws.requirement_path.unlink(missing_ok=True)
        reason = str(exc)[:300]
        for run in db.list_step_runs(tid):
            if run["stage"] == "clarify" and run["status"] == "RUNNING":
                db.finish_step_run(run["id"], status="FAILED", exit_code=1, summary=reason)
        db.add_event(tid, "REQUIREMENT_SYNC_FAILED",
                     f"{source}同步失败，已保留原文，可手动重试。{reason}", payload)
        cancel = runner._get_cancel_event(tid)
        if automatic and cancel and cancel.is_set():
            raise
