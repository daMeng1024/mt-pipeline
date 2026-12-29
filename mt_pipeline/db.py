"""SQLite 持久化层：支持平滑列迁移、任务状态机、会话映射、轨迹与多轮对话留痕。"""

from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional

from mt_pipeline.config import RepoPoolEntry


def utc_now_iso() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    zentao_id TEXT NOT NULL,
    item_type TEXT NOT NULL DEFAULT 'task',
    zentao_url TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    project TEXT NOT NULL DEFAULT 'trade_cloud',
    selftest_mode TEXT NOT NULL DEFAULT 'auto_local',
    test_command TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'QUEUED',
    current_stage TEXT NOT NULL DEFAULT 'intake',
    repo_slot TEXT,
    repo_path TEXT,
    branch_name TEXT,
    workspace_dir TEXT,
    user_notes TEXT NOT NULL DEFAULT '',
    zentao_json TEXT NOT NULL DEFAULT '{}',
    engine_overrides_json TEXT NOT NULL DEFAULT '{}',
    extra_context_json TEXT NOT NULL DEFAULT '{}',
    session_map_json TEXT NOT NULL DEFAULT '{}',
    total_cost_usd REAL NOT NULL DEFAULT 0.0,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS repo_slots (
    name TEXT PRIMARY KEY,
    project TEXT NOT NULL,
    path TEXT NOT NULL,
    base_branch TEXT NOT NULL DEFAULT 'master',
    lock_task_id INTEGER,
    locked_at TEXT,
    FOREIGN KEY(lock_task_id) REFERENCES tasks(id)
);

CREATE TABLE IF NOT EXISTS step_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    stage TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    engine TEXT NOT NULL DEFAULT 'script',
    model TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'RUNNING',
    command TEXT NOT NULL DEFAULT '',
    exit_code INTEGER,
    log_path TEXT NOT NULL DEFAULT '',
    trace_path TEXT NOT NULL DEFAULT '',
    cost_usd REAL NOT NULL DEFAULT 0.0,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    denials_json TEXT NOT NULL DEFAULT '[]',
    summary TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    finished_at TEXT,
    FOREIGN KEY(task_id) REFERENCES tasks(id)
);

CREATE TABLE IF NOT EXISTS task_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    FOREIGN KEY(task_id) REFERENCES tasks(id)
);

CREATE TABLE IF NOT EXISTS task_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    stage TEXT NOT NULL DEFAULT 'analyze',
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    FOREIGN KEY(task_id) REFERENCES tasks(id)
);

CREATE TABLE IF NOT EXISTS product_inquiries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'DRAFT',
    channel TEXT NOT NULL DEFAULT 'group',
    product_source TEXT NOT NULL DEFAULT '',
    product_name TEXT NOT NULL DEFAULT '',
    product_user_id TEXT NOT NULL DEFAULT '',
    product_open_id TEXT NOT NULL DEFAULT '',
    product_title TEXT NOT NULL DEFAULT '',
    tester_name TEXT NOT NULL DEFAULT '',
    tester_user_id TEXT NOT NULL DEFAULT '',
    group_id TEXT NOT NULL DEFAULT '',
    group_name TEXT NOT NULL DEFAULT '',
    extra_member_ids_json TEXT NOT NULL DEFAULT '[]',
    tech_questions_json TEXT NOT NULL DEFAULT '[]',
    biz_questions_json TEXT NOT NULL DEFAULT '[]',
    draft_title TEXT NOT NULL DEFAULT '',
    draft_content TEXT NOT NULL DEFAULT '',
    sent_msg_id TEXT NOT NULL DEFAULT '',
    sent_at TEXT NOT NULL DEFAULT '',
    last_polled_at TEXT NOT NULL DEFAULT '',
    seen_msg_ids_json TEXT NOT NULL DEFAULT '[]',
    replies_json TEXT NOT NULL DEFAULT '[]',
    pending_replies_json TEXT NOT NULL DEFAULT '[]',
    error_message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY(task_id) REFERENCES tasks(id)
);

CREATE TABLE IF NOT EXISTS global_settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
CREATE INDEX IF NOT EXISTS idx_step_runs_task ON step_runs(task_id, id);
CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id, id);
CREATE INDEX IF NOT EXISTS idx_task_messages_task ON task_messages(task_id, id);
CREATE INDEX IF NOT EXISTS idx_product_inquiries_task ON product_inquiries(task_id, id);
CREATE INDEX IF NOT EXISTS idx_product_inquiries_status ON product_inquiries(status);
"""

# 兼容已有旧版 SQLite 数据库的在线列迁移清单
MIGRATIONS: Dict[str, List[tuple[str, str]]] = {
    "tasks": [
        ("selftest_mode", "TEXT NOT NULL DEFAULT 'auto_local'"),
        ("test_command", "TEXT NOT NULL DEFAULT ''"),
        ("session_map_json", "TEXT NOT NULL DEFAULT '{}'"),
        ("total_cost_usd", "REAL NOT NULL DEFAULT 0.0"),
    ],
    "step_runs": [
        ("session_id", "TEXT NOT NULL DEFAULT ''"),
        ("trace_path", "TEXT NOT NULL DEFAULT ''"),
        ("cost_usd", "REAL NOT NULL DEFAULT 0.0"),
        ("duration_ms", "INTEGER NOT NULL DEFAULT 0"),
        ("denials_json", "TEXT NOT NULL DEFAULT '[]'"),
    ],
    "product_inquiries": [
        ("channel", "TEXT NOT NULL DEFAULT 'group'"),
        ("product_open_id", "TEXT NOT NULL DEFAULT ''"),
        ("tester_name", "TEXT NOT NULL DEFAULT ''"),
        ("tester_user_id", "TEXT NOT NULL DEFAULT ''"),
        ("group_id", "TEXT NOT NULL DEFAULT ''"),
        ("group_name", "TEXT NOT NULL DEFAULT ''"),
        ("extra_member_ids_json", "TEXT NOT NULL DEFAULT '[]'"),
        ("sent_msg_id", "TEXT NOT NULL DEFAULT ''"),
        ("pending_replies_json", "TEXT NOT NULL DEFAULT '[]'"),
    ],
}


class Database:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = sqlite3.connect(str(self.db_path), timeout=30.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)
            for table, cols in MIGRATIONS.items():
                existing = {
                    row["name"]
                    for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
                }
                for col_name, col_def in cols:
                    if col_name not in existing:
                        conn.execute(
                            f"ALTER TABLE {table} ADD COLUMN {col_name} {col_def}"
                        )

    # ---------- repo_slots ----------
    def sync_repo_slots(self, entries: List[RepoPoolEntry]) -> None:
        with self.connect() as conn:
            for e in entries:
                conn.execute(
                    """
                    INSERT INTO repo_slots(name, project, path, base_branch)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(name) DO UPDATE SET
                        project = excluded.project,
                        path = excluded.path,
                        base_branch = excluded.base_branch
                    """,
                    (e.name, e.project, e.path, e.base_branch),
                )

    def list_repo_slots(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT r.*, t.zentao_id AS lock_zentao_id, t.title AS lock_task_title,
                       t.status AS lock_task_status
                FROM repo_slots r
                LEFT JOIN tasks t ON r.lock_task_id = t.id
                ORDER BY r.project, r.name
                """
            ).fetchall()
            return [dict(r) for r in rows]

    # ---------- product_inquiries (产品业务沟通单) ----------
    def _hydrate_inquiry(self, row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        for col, key in [
            ("extra_member_ids_json", "extra_member_ids"),
            ("tech_questions_json", "tech_questions"),
            ("biz_questions_json", "biz_questions"),
            ("seen_msg_ids_json", "seen_msg_ids"),
            ("replies_json", "replies"),
            ("pending_replies_json", "pending_replies"),
        ]:
            try:
                d[key] = json.loads(d.get(col) or "[]")
            except json.JSONDecodeError:
                d[key] = []
        return d

    def get_latest_inquiry(self, task_id: int) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM product_inquiries WHERE task_id = ? ORDER BY id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            return self._hydrate_inquiry(row) if row else None

    def get_inquiry(self, inquiry_id: int) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM product_inquiries WHERE id = ?", (inquiry_id,)
            ).fetchone()
            return self._hydrate_inquiry(row) if row else None

    def list_waiting_inquiries(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM product_inquiries WHERE status = 'SENT_WAITING' ORDER BY id ASC"
            ).fetchall()
            return [self._hydrate_inquiry(r) for r in rows]

    def create_inquiry(
        self,
        *,
        task_id: int,
        channel: str = "group",
        product_source: str = "",
        product_name: str = "",
        product_user_id: str = "",
        product_open_id: str = "",
        product_title: str = "",
        tester_name: str = "",
        tester_user_id: str = "",
        group_name: str = "",
        tech_questions: Optional[List[str]] = None,
        biz_questions: Optional[List[str]] = None,
        draft_title: str = "",
        draft_content: str = "",
        status: str = "DRAFT",
    ) -> Dict[str, Any]:
        now = utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO product_inquiries (
                    task_id, status, channel, product_source, product_name,
                    product_user_id, product_open_id, product_title,
                    tester_name, tester_user_id, group_name,
                    tech_questions_json, biz_questions_json, draft_title, draft_content,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    task_id,
                    status,
                    channel,
                    product_source,
                    product_name,
                    product_user_id,
                    product_open_id,
                    product_title,
                    tester_name,
                    tester_user_id,
                    group_name,
                    json.dumps(tech_questions or [], ensure_ascii=False),
                    json.dumps(biz_questions or [], ensure_ascii=False),
                    draft_title,
                    draft_content,
                    now,
                    now,
                ),
            )
            iid = cur.lastrowid
        assert iid is not None
        return self.get_inquiry(int(iid))  # type: ignore[return-value]

    def update_inquiry(self, inquiry_id: int, **fields: Any) -> Dict[str, Any]:
        if not fields:
            inq = self.get_inquiry(inquiry_id)
            assert inq is not None
            return inq
        mapped: Dict[str, Any] = {}
        json_map = {
            "extra_member_ids": "extra_member_ids_json",
            "tech_questions": "tech_questions_json",
            "biz_questions": "biz_questions_json",
            "seen_msg_ids": "seen_msg_ids_json",
            "replies": "replies_json",
            "pending_replies": "pending_replies_json",
        }
        for k, v in fields.items():
            if k in json_map:
                mapped[json_map[k]] = json.dumps(v, ensure_ascii=False)
            else:
                mapped[k] = v
        mapped["updated_at"] = utc_now_iso()
        cols = ", ".join(f"{k} = ?" for k in mapped.keys())
        vals = list(mapped.values()) + [inquiry_id]
        with self.connect() as conn:
            conn.execute(f"UPDATE product_inquiries SET {cols} WHERE id = ?", vals)
        inq = self.get_inquiry(inquiry_id)
        assert inq is not None
        return inq

    def get_repo_slot(self, name: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM repo_slots WHERE name = ?", (name,)
            ).fetchone()
            return dict(row) if row else None

    def list_task_locked_slots(self, task_id: int) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM repo_slots WHERE lock_task_id = ? ORDER BY project, name",
                (int(task_id),),
            ).fetchall()
            return [dict(r) for r in rows]

    def release_all_task_repo_slots(self, task_id: int) -> List[str]:
        slots = [r["name"] for r in self.list_task_locked_slots(task_id)]
        if not slots:
            return []
        with self.connect() as conn:
            conn.execute(
                "UPDATE repo_slots SET lock_task_id = NULL, locked_at = NULL WHERE lock_task_id = ?",
                (int(task_id),),
            )
        return slots

    def lock_repo_slot(self, slot_name: str, task_id: int) -> bool:
        now = utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                UPDATE repo_slots
                SET lock_task_id = ?, locked_at = ?
                WHERE name = ? AND (lock_task_id IS NULL OR lock_task_id = ?)
                """,
                (task_id, now, slot_name, task_id),
            )
            return cur.rowcount == 1

    def release_repo_slot(
        self, slot_name: str, task_id: Optional[int] = None
    ) -> bool:
        with self.connect() as conn:
            if task_id is not None:
                cur = conn.execute(
                    """
                    UPDATE repo_slots
                    SET lock_task_id = NULL, locked_at = NULL
                    WHERE name = ? AND lock_task_id = ?
                    """,
                    (slot_name, task_id),
                )
            else:
                cur = conn.execute(
                    """
                    UPDATE repo_slots
                    SET lock_task_id = NULL, locked_at = NULL
                    WHERE name = ?
                    """,
                    (slot_name,),
                )
            return cur.rowcount == 1

    # ---------- tasks ----------
    def create_task(
        self,
        *,
        zentao_id: str,
        item_type: str,
        zentao_url: str,
        title: str,
        project: str,
        selftest_mode: str = "auto_local",
        test_command: str = "",
        user_notes: str = "",
        repo_slot: Optional[str] = None,
        branch_name: Optional[str] = None,
        engine_overrides: Optional[Dict[str, Any]] = None,
        extra_context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        now = utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO tasks (
                    zentao_id, item_type, zentao_url, title, project,
                    selftest_mode, test_command,
                    status, current_stage, repo_slot, branch_name,
                    user_notes, engine_overrides_json, extra_context_json,
                    session_map_json, total_cost_usd, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'QUEUED', 'intake', ?, ?, ?, ?, ?, '{}', 0.0, ?, ?)
                """,
                (
                    zentao_id,
                    item_type,
                    zentao_url,
                    title,
                    project,
                    selftest_mode,
                    test_command,
                    repo_slot,
                    branch_name,
                    user_notes,
                    json.dumps(engine_overrides or {}, ensure_ascii=False),
                    json.dumps(extra_context or {}, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            task_id = cur.lastrowid
        assert task_id is not None
        return self.get_task(task_id)  # type: ignore[return-value]

    def _hydrate_task(self, row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        for col, key in [
            ("zentao_json", "zentao_data"),
            ("engine_overrides_json", "engine_overrides"),
            ("extra_context_json", "extra_context"),
            ("session_map_json", "session_map"),
        ]:
            try:
                d[key] = json.loads(d.get(col) or "{}")
            except json.JSONDecodeError:
                d[key] = {}
        d.setdefault("selftest_mode", "auto_local")
        d.setdefault("test_command", "")
        d.setdefault("total_cost_usd", 0.0)
        return d

    def get_task(self, task_id: int) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            return self._hydrate_task(row) if row else None

    def latest_task_for_release(self, zentao_id: str, item_type: str = "") -> Optional[Dict[str, Any]]:
        # 不受控制台列表分页限制，旧任务按单号上线时也要检查验收。
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM tasks WHERE zentao_id = ? AND status != 'CANCELLED' "
                "AND (? = '' OR item_type = ?) ORDER BY id DESC LIMIT 1",
                (zentao_id, item_type, item_type),
            ).fetchone()
            return self._hydrate_task(row) if row else None

    def list_tasks(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM tasks ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._hydrate_task(r) for r in rows]

    def update_task(self, task_id: int, **fields: Any) -> Dict[str, Any]:
        if not fields:
            task = self.get_task(task_id)
            assert task is not None
            return task

        mapped: Dict[str, Any] = {}
        json_map = {
            "zentao_data": "zentao_json",
            "engine_overrides": "engine_overrides_json",
            "extra_context": "extra_context_json",
            "session_map": "session_map_json",
        }
        for k, v in fields.items():
            if k in json_map:
                mapped[json_map[k]] = json.dumps(v, ensure_ascii=False)
            else:
                mapped[k] = v
        mapped["updated_at"] = utc_now_iso()

        cols = ", ".join(f"{k} = ?" for k in mapped.keys())
        vals = list(mapped.values()) + [task_id]
        with self.connect() as conn:
            conn.execute(f"UPDATE tasks SET {cols} WHERE id = ?", vals)
        task = self.get_task(task_id)
        assert task is not None
        return task

    def freeze_spec_approval(self, task: dict, extra: dict, updates: dict) -> bool:
        """单进程数据库锁内核对页面读取的快照，审批、验收项与引擎选项一次写入。"""
        with self._lock:
            latest = self.get_task(task["id"])
            if (not latest or latest["status"] != "WAIT_PLAN_APPROVAL"
                    or latest["extra_context"].get("approved_spec")
                    or any(latest[k] != task[k] for k in (
                        "extra_context", "project", "repo_path", "selftest_mode", "test_command",
                        "engine_overrides", "session_map"))
                    or (self.get_latest_inquiry(task["id"]) or {}).get("pending_replies")):
                return False
            self.update_task(task["id"], extra_context=extra, current_stage="implement",
                             status="IMPLEMENTING", **updates)
            return True

    def save_stage_session(self, task_id: int, stage: str, session_id: str) -> None:
        if not session_id:
            return
        with self._lock:
            task = self.get_task(task_id)
            if not task:
                return
            smap = dict(task.get("session_map") or {})
            smap[stage] = session_id
            self.update_task(task_id, session_map=smap)

    def mutate_extra_context(
        self, task_id: int, mutator: Callable[[Dict[str, Any]], None]
    ) -> Dict[str, Any]:
        """在可重入锁内原子读-改-写 tasks.extra_context_json，防止主线程与并行协线程互相覆盖。"""
        with self._lock:
            task = self.get_task(task_id)
            if not task:
                return {}
            extra = dict(task.get("extra_context") or {})
            mutator(extra)
            self.update_task(task_id, extra_context=extra)
            return extra

    def add_task_cost(self, task_id: int, delta_usd: float) -> None:
        if not delta_usd or delta_usd <= 0:
            return
        with self.connect() as conn:
            conn.execute(
                "UPDATE tasks SET total_cost_usd = COALESCE(total_cost_usd, 0) + ?, updated_at = ? WHERE id = ?",
                (float(delta_usd), utc_now_iso(), task_id),
            )

    # ---------- step_runs ----------
    def create_step_run(
        self,
        *,
        task_id: int,
        stage: str,
        engine: str,
        model: str = "",
        command: str = "",
        log_path: str = "",
        trace_path: str = "",
    ) -> int:
        now = utc_now_iso()
        with self.connect() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(attempt), 0) AS m FROM step_runs WHERE task_id = ? AND stage = ?",
                (task_id, stage),
            ).fetchone()
            attempt = int(row["m"]) + 1 if row else 1
            cur = conn.execute(
                """
                INSERT INTO step_runs(
                    task_id, stage, attempt, engine, model, status,
                    command, log_path, trace_path, started_at
                ) VALUES (?, ?, ?, ?, ?, 'RUNNING', ?, ?, ?, ?)
                """,
                (task_id, stage, attempt, engine, model, command, log_path, trace_path, now),
            )
            assert cur.lastrowid is not None
            return int(cur.lastrowid)

    def update_step_run(
        self,
        run_id: int,
        *,
        summary: Optional[str] = None,
        log_path: Optional[str] = None,
        trace_path: Optional[str] = None,
        command: Optional[str] = None,
        session_id: Optional[str] = None,
    ) -> None:
        fields: Dict[str, Any] = {}
        if summary is not None:
            fields["summary"] = summary
        if log_path is not None:
            fields["log_path"] = log_path
        if trace_path is not None:
            fields["trace_path"] = trace_path
        if command is not None:
            fields["command"] = command
        if session_id is not None:
            fields["session_id"] = session_id
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields.keys())
        vals = list(fields.values()) + [run_id]
        with self.connect() as conn:
            conn.execute(f"UPDATE step_runs SET {cols} WHERE id = ?", vals)

    def finish_step_run(
        self,
        run_id: int,
        *,
        status: str,
        exit_code: int,
        summary: str = "",
        command: Optional[str] = None,
        session_id: Optional[str] = None,
        cost_usd: Optional[float] = None,
        duration_ms: Optional[int] = None,
        denials: Optional[List[str]] = None,
    ) -> None:
        now = utc_now_iso()
        fields: Dict[str, Any] = {
            "status": status,
            "exit_code": exit_code,
            "summary": summary,
            "finished_at": now,
        }
        if command is not None:
            fields["command"] = command
        if session_id is not None:
            fields["session_id"] = session_id
        if cost_usd is not None:
            fields["cost_usd"] = float(cost_usd)
        if duration_ms is not None:
            fields["duration_ms"] = int(duration_ms)
        if denials is not None:
            fields["denials_json"] = json.dumps(denials, ensure_ascii=False)
        cols = ", ".join(f"{k} = ?" for k in fields.keys())
        vals = list(fields.values()) + [run_id]
        with self.connect() as conn:
            conn.execute(f"UPDATE step_runs SET {cols} WHERE id = ?", vals)

    def list_step_runs(self, task_id: int) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM step_runs WHERE task_id = ? ORDER BY id DESC",
                (task_id,),
            ).fetchall()
            out: List[Dict[str, Any]] = []
            for r in rows:
                d = dict(r)
                try:
                    d["denials"] = json.loads(d.get("denials_json") or "[]")
                except json.JSONDecodeError:
                    d["denials"] = []
                out.append(d)
            return out

    # ---------- task_events ----------
    def add_event(
        self,
        task_id: int,
        event_type: str,
        message: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> None:
        now = utc_now_iso()
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO task_events(task_id, event_type, message, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    task_id,
                    event_type,
                    message,
                    json.dumps(payload or {}, ensure_ascii=False),
                    now,
                ),
            )

    def latest_acceptance_note(self, task_id: int) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT payload_json FROM task_events WHERE task_id = ? AND event_type = 'ACCEPTANCE_NOTE' "
                "ORDER BY id DESC LIMIT 1", (task_id,),
            ).fetchone()
            return json.loads(row["payload_json"]) if row else None

    def list_events(
        self, task_id: int, limit: int = 100, *, types: tuple[str, ...] = ()
    ) -> List[Dict[str, Any]]:
        scope = " AND event_type IN (" + ",".join("?" for _ in types) + ")" if types else ""
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM task_events WHERE task_id = ?" + scope + " ORDER BY id DESC LIMIT ?",
                (task_id, *types, limit),
            ).fetchall()
            res: List[Dict[str, Any]] = []
            for r in rows:
                d = dict(r)
                try:
                    d["payload"] = json.loads(d.get("payload_json") or "{}")
                except json.JSONDecodeError:
                    d["payload"] = {}
                res.append(d)
            return res

    # ---------- task_messages (多轮对话留痕) ----------
    def add_message(
        self,
        task_id: int,
        *,
        stage: str,
        role: str,
        content: str,
        session_id: str = "",
        created_at: Optional[str] = None,
    ) -> int:
        now = created_at or utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO task_messages(task_id, stage, role, content, session_id, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (task_id, stage, role, content, session_id, now),
            )
            assert cur.lastrowid is not None
            return int(cur.lastrowid)

    def list_messages(self, task_id: int, stage: Optional[str] = None) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            if stage:
                rows = conn.execute(
                    "SELECT * FROM task_messages WHERE task_id = ? AND stage = ? ORDER BY id ASC",
                    (task_id, stage),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM task_messages WHERE task_id = ? ORDER BY id ASC",
                    (task_id,),
                ).fetchall()
            return [dict(r) for r in rows]

    # ---------- product_inquiries (产品业务沟通单) ----------
    def _hydrate_inquiry(self, row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        for col, key in [
            ("extra_member_ids_json", "extra_member_ids"),
            ("tech_questions_json", "tech_questions"),
            ("biz_questions_json", "biz_questions"),
            ("seen_msg_ids_json", "seen_msg_ids"),
            ("replies_json", "replies"),
            ("pending_replies_json", "pending_replies"),
        ]:
            try:
                d[key] = json.loads(d.get(col) or "[]")
            except json.JSONDecodeError:
                d[key] = []
        return d

    def get_latest_inquiry(self, task_id: int) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM product_inquiries WHERE task_id = ? ORDER BY id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            return self._hydrate_inquiry(row) if row else None

    def get_inquiry(self, inquiry_id: int) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM product_inquiries WHERE id = ?", (inquiry_id,)
            ).fetchone()
            return self._hydrate_inquiry(row) if row else None

    def list_waiting_inquiries(self) -> List[Dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM product_inquiries WHERE status = 'SENT_WAITING' ORDER BY id ASC"
            ).fetchall()
            return [self._hydrate_inquiry(r) for r in rows]

    def create_inquiry(
        self,
        *,
        task_id: int,
        channel: str = "group",
        product_source: str = "",
        product_name: str = "",
        product_user_id: str = "",
        product_open_id: str = "",
        product_title: str = "",
        tester_name: str = "",
        tester_user_id: str = "",
        group_name: str = "",
        tech_questions: Optional[List[str]] = None,
        biz_questions: Optional[List[str]] = None,
        draft_title: str = "",
        draft_content: str = "",
        status: str = "DRAFT",
    ) -> Dict[str, Any]:
        now = utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO product_inquiries (
                    task_id, status, channel, product_source, product_name,
                    product_user_id, product_open_id, product_title,
                    tester_name, tester_user_id, group_name,
                    tech_questions_json, biz_questions_json, draft_title, draft_content,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    task_id,
                    status,
                    channel,
                    product_source,
                    product_name,
                    product_user_id,
                    product_open_id,
                    product_title,
                    tester_name,
                    tester_user_id,
                    group_name,
                    json.dumps(tech_questions or [], ensure_ascii=False),
                    json.dumps(biz_questions or [], ensure_ascii=False),
                    draft_title,
                    draft_content,
                    now,
                    now,
                ),
            )
            iid = cur.lastrowid
        assert iid is not None
        return self.get_inquiry(int(iid))  # type: ignore[return-value]

    def update_inquiry(self, inquiry_id: int, **fields: Any) -> Dict[str, Any]:
        if not fields:
            inq = self.get_inquiry(inquiry_id)
            assert inq is not None
            return inq
        mapped: Dict[str, Any] = {}
        json_map = {
            "extra_member_ids": "extra_member_ids_json",
            "tech_questions": "tech_questions_json",
            "biz_questions": "biz_questions_json",
            "seen_msg_ids": "seen_msg_ids_json",
            "replies": "replies_json",
            "pending_replies": "pending_replies_json",
        }
        for k, v in fields.items():
            if k in json_map:
                mapped[json_map[k]] = json.dumps(v, ensure_ascii=False)
            else:
                mapped[k] = v
        mapped["updated_at"] = utc_now_iso()
        cols = ", ".join(f"{k} = ?" for k in mapped.keys())
        vals = list(mapped.values()) + [inquiry_id]
        with self.connect() as conn:
            conn.execute(f"UPDATE product_inquiries SET {cols} WHERE id = ?", vals)
        inq = self.get_inquiry(inquiry_id)
        assert inq is not None
        return inq

    # ---------- global_settings (页面可配全局默认值覆盖层) ----------
    def get_setting_with_meta(self, key: str) -> Optional[Dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT key, value_json, updated_at FROM global_settings WHERE key = ?",
                (str(key),),
            ).fetchone()
            if not row:
                return None
            try:
                val = json.loads(row["value_json"] or "{}")
            except json.JSONDecodeError:
                val = {}
            return {
                "key": row["key"],
                "value": val,
                "updated_at": row["updated_at"],
            }

    def get_setting(self, key: str, default: Any = None) -> Any:
        rec = self.get_setting_with_meta(key)
        return rec["value"] if rec is not None else default

    def set_setting(self, key: str, value: Any) -> None:
        now = utc_now_iso()
        raw = json.dumps(value, ensure_ascii=False)
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO global_settings (key, value_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (str(key), raw, now),
            )

    def delete_setting(self, key: str) -> None:
        with self.connect() as conn:
            conn.execute("DELETE FROM global_settings WHERE key = ?", (str(key),))
