"""人工接管的事务、入口和线程互斥。只使用临时数据库。"""
import sqlite3
import threading

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig
from mt_pipeline.dingtalk_bot import _is_active_task, _task_status_label


@pytest.fixture
def flow(tmp_path):
    app = create_app(AppConfig(
        paths={"db_path": str(tmp_path / "db"), "log_dir": str(tmp_path / "logs"),
               "agent_workspace_root": str(tmp_path)},
        notifications={"enabled": False}, mr_watch={"enabled": False}, product_qa={"enabled": False},
        master_release={"enabled": False, "state_file": str(tmp_path / "release.json")},
        repo_pool=[{"name": n, "path": str(tmp_path / n), "project": "trade"} for n in ("a", "b", "c")],
    ))
    ctx = app.state.ctx
    db = ctx.db
    def create(zid):
        return db.create_task(zentao_id=zid, item_type="task", zentao_url="", title="测试", project="trade")["id"]
    tid, other = create("19094"), create("19088")
    assert db.lock_repo_slot("a", tid) and db.lock_repo_slot("b", tid) and db.lock_repo_slot("c", other)
    db.update_task(tid, status="FAILED", current_stage="selftest", repo_slot="a", branch_name="feature/test",
                   error_message="原阻塞", extra_context={"marker": True})
    return TestClient(app), ctx, tid, f"/api/tasks/{tid}"


def test_takeover_preserves_history_and_only_releases_owned_slots(flow):
    client, ctx, tid, url = flow
    db = ctx.db
    assert client.get(url).json()["task"]["can_take_over"]
    assert client.post(url + "/takeover").json() == {"ok": True, "released_repo_slots": ["a", "b"]}
    task = client.get(url).json()["task"]
    assert task["status"] == "MANUAL_TAKEOVER" and not task["can_take_over"]
    assert task["current_stage"] == "selftest" and task["error_message"] == "原阻塞"
    assert task["branch_name"] == "feature/test" and task["extra_context"]["marker"]
    assert task["repo_slot"] is None and not db.list_task_locked_slots(tid)
    assert db.get_repo_slot("c")["lock_task_id"] is not None
    assert not _is_active_task(task) and _task_status_label(task) == "人工接管"
    for action in ("takeover", "cancel", "start", "retry", "stop", "code-feedback"):
        assert client.post(url + "/" + action, json={}).status_code == 409
    with pytest.raises(RuntimeError, match="人工接管"):
        ctx.runner.start_to_plan_gate(tid)
    events = db.list_events(tid, types=("TASK_MANUAL_TAKEOVER",))
    assert len(events) == 1 and events[0]["payload"]["previous_status"] == "FAILED"


@pytest.mark.parametrize("status", ["DELIVERED", "CANCELLED", "SELFTESTING", "DELIVERING"])
def test_reject_invalid_state(flow, status):
    client, ctx, tid, url = flow
    ctx.db.update_task(tid, status=status)
    assert client.post(url + "/takeover").status_code == 409
    assert ctx.db.get_task(tid)["status"] == status
    assert len(ctx.db.list_task_locked_slots(tid)) == 2


def test_active_threads_and_stale_binding(flow, monkeypatch):
    client, ctx, tid, url = flow
    ctx.db.update_task(tid, status="WAIT_PLAN_APPROVAL")
    ctx.runner._active_tasks[tid] = threading.current_thread()
    assert client.post(url + "/takeover").status_code == 409
    ctx.runner._active_tasks.clear()
    with monkeypatch.context() as m:
        m.setattr(ctx.runner._data_prep, "has_active_threads", lambda _: True)
        assert client.post(url + "/takeover").status_code == 409
    ctx.db.release_all_task_repo_slots(tid)
    assert ctx.db.lock_repo_slot("a", ctx.db.get_repo_slot("c")["lock_task_id"])
    assert client.post(url + "/takeover").json()["released_repo_slots"] == []
    assert ctx.db.get_repo_slot("a")["lock_task_id"] is not None
    assert client.post("/api/tasks/99999/takeover").status_code == 404


def test_event_failure_rolls_back_status_and_locks(flow):
    _, ctx, tid, _ = flow
    with ctx.db.connect() as conn:
        conn.execute("CREATE TRIGGER reject_event BEFORE INSERT ON task_events "
                     "BEGIN SELECT RAISE(ABORT, 'failed'); END")
    with pytest.raises(sqlite3.IntegrityError):
        ctx.runner.take_over(tid)
    assert ctx.db.get_task(tid)["status"] == "FAILED"
    assert len(ctx.db.list_task_locked_slots(tid)) == 2
