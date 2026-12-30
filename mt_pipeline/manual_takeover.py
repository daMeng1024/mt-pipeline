"""流水线中途交给人工处理。只变更本地台账，不操作 Git 或运行中的服务。"""

import json
import sqlite3

from mt_pipeline.db import utc_now_iso
from mt_pipeline.models import TaskStatus

ELIGIBLE = {
    TaskStatus.QUEUED, TaskStatus.FAILED, TaskStatus.WAIT_PLAN_APPROVAL,
    TaskStatus.WAIT_MANUAL_SELFTEST, TaskStatus.WAIT_REVIEW_DECISION, TaskStatus.WAIT_MR_APPROVAL,
}


def take_over(conn: sqlite3.Connection, task_id: int) -> list[str]:
    """由调用方提交或回滚。先取得写锁，再核对状态和实际槽位归属。"""
    conn.execute("BEGIN IMMEDIATE")
    row = conn.execute(
        "SELECT status, current_stage, extra_context_json FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if not row:
        raise LookupError(f"未找到任务 #{task_id}")
    status, stage, context = row
    if status not in ELIGIBLE:
        raise ValueError("仅待启动、等待人工确认或已中断的任务支持接管")
    slots = [r[0] for r in conn.execute(
        "SELECT name FROM repo_slots WHERE lock_task_id = ? ORDER BY name", (task_id,)
    )]
    extra = json.loads(context or "{}")
    if slots:
        released = extra.get("released_repo_slots") or []
        extra["released_repo_slots"] = list(dict.fromkeys([*released, *slots]))
        extra["released_repo_slot"] = slots[0]
    now = utc_now_iso()
    conn.execute(
        "UPDATE repo_slots SET lock_task_id = NULL, locked_at = NULL WHERE lock_task_id = ?",
        (task_id,),
    )
    conn.execute(
        "UPDATE tasks SET status = ?, repo_slot = NULL, extra_context_json = ?, updated_at = ? WHERE id = ?",
        (TaskStatus.MANUAL_TAKEOVER.value, json.dumps(extra, ensure_ascii=False), now, task_id),
    )
    message = f"人工接管，保留阶段 {stage}。" + ("已释放仓库锁 " + "、".join(slots) if slots else "无占用仓库")
    payload = {"previous_status": status, "stage": stage, "released_repo_slots": slots}
    conn.execute(
        "INSERT INTO task_events(task_id, event_type, message, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
        (task_id, "TASK_MANUAL_TAKEOVER", message, json.dumps(payload, ensure_ascii=False), now),
    )
    return slots
