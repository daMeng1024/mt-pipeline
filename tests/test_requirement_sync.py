"""需求联动使用临时仓库与 mock，覆盖审批、手动草稿和失败重试。"""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from mt_pipeline import requirement_sync
from mt_pipeline.app import create_app
from mt_pipeline.engines import EngineResult
from mt_pipeline.workspace import TaskWorkspace
from tests.test_pipeline_enhancements import _init_git_repo, _make_test_config


@pytest.fixture
def case(tmp_path):
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    app = create_app(_make_test_config(tmp_path, repo))
    client = TestClient(app)
    ctx = app.state.ctx
    tid = client.post("/api/tasks", json={
        "zentao_ref": "bug-20394", "manual_title": "装箱校验", "project": "trade_cloud",
        "skip_zentao_fetch": True, "auto_start": False,
    }).json()["task"]["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)
    task = ctx.db.get_task(tid)
    assert task["status"] == "WAIT_PLAN_APPROVAL"
    ws = TaskWorkspace(tmp_path, task["workspace_dir"])
    return client, ctx, tid, ws, f"/api/tasks/{tid}"


def test_unchanged_and_manual_sync_before_approval(case):
    client, ctx, tid, ws, url = case
    def info():
        return client.get(url).json()["artifacts"]["requirement_sync"]

    assert not info()["pending"]
    ws.write_text(ws.plan_path, ws.read_text(ws.plan_path), updated_at="2001-01-01 00:00:00")
    assert not info()["pending"]
    assert client.post(url + "/requirement-sync").status_code == 409
    ctx.runner.chat_plan(tid, message="禁止装箱后修改数量", sync=True)
    assert info()["pending"]
    plan = ws.read_text(ws.plan_path)
    assert client.post(url + "/requirement-sync").status_code == 200
    ctx.runner.wait_for_idle(tid)
    assert not info()["pending"]
    assert ws.read_text(ws.plan_path) == plan
    assert ctx.db.get_task(tid)["status"] == "WAIT_PLAN_APPROVAL"
    assert client.post(url + "/approve-plan", json={"selftest_mode": "unit_only"}).is_success
    ctx.runner.wait_for_idle(tid)
    runs = ctx.db.list_step_runs(tid)
    assert sum(r["stage"] == "clarify" for r in runs) == 2
    assert ctx.db.get_task(tid)["status"] == "WAIT_MR_APPROVAL"
    assert any(e["event_type"] == "REQUIREMENT_SYNC_SKIPPED" for e in ctx.db.list_events(tid))


def test_approved_plan_refreshes_both_before_implement(case, monkeypatch):
    client, ctx, tid, ws, url = case
    before = ws.read_text(ws.requirement_path)
    revised = '# 新方案\n装箱后禁止修改配货数量'
    updated = '# 解读\n装箱后锁定配货数量。\n```mermaid\nflowchart TD\nA["已装箱"] --> B["禁止修改"]\n```'
    order = []
    def engine(cfg, **kw):
        order.append(kw["stage"])
        assert "装箱后禁止修改配货数量" in kw["prompt"] and "保留移除入口" in kw["prompt"]
        return EngineResult(0, updated, "mock", "")
    monkeypatch.setattr("mt_pipeline.runner.run_engine", engine)
    monkeypatch.setattr(ctx.runner, "_stage_implement", lambda *a, **kw: order.append("implement"))
    monkeypatch.setattr(ctx.runner, "_continue_from_build_test", lambda *a: None)
    assert client.post(url + "/approve-plan", json={
        "plan_content": revised, "extra_instructions": "保留移除入口",
    }).is_success
    ctx.runner.wait_for_idle(tid)
    assert order == ["clarify", "implement"]
    assert ws.read_text(ws.requirement_path) != before
    data = client.get(url).json()["artifacts"]
    assert "锁定配货数量" in data["requirement_md"] and 'B["禁止修改"]' in data["requirement_md"]
    assert not data["requirement_sync"]["pending"]
    history = client.get(url + "/requirement-sync/history").json()["history"]
    assert any("装箱后禁止修改" in h["diff"] for h in history)
    assert any("锁定配货数量" in h["diff"] for h in history)
    assert any("保留移除入口" in h["instructions"] for h in history)


@pytest.mark.parametrize("mode", ["missing_diagram", "exception", "empty"])
def test_failure_preserves_original_continues_and_manual_retry(case, monkeypatch, mode):
    client, ctx, tid, ws, url = case
    original = ws.requirement_path.read_bytes()
    called = []
    def fail(cfg, **kw):
        if mode == "exception":
            ws.requirement_path.write_text("中途写坏")
            raise RuntimeError("模拟引擎异常")
        return EngineResult(0, "只有正文" if mode == "missing_diagram" else "", "mock", "")

    with monkeypatch.context() as patch:
        patch.setattr("mt_pipeline.runner.run_engine", fail)
        patch.setattr(ctx.runner, "_stage_implement", lambda *a, **kw: called.append("implement"))
        patch.setattr(ctx.runner, "_continue_from_build_test", lambda *a: None)
        ctx.runner.approve_plan_and_continue(tid, sync=True, extra_instructions="只允许移除")
    assert called == ["implement"]
    assert ws.requirement_path.read_bytes() == original
    assert all(r["status"] != "RUNNING" for r in ctx.db.list_step_runs(tid))
    assert client.get(url).json()["artifacts"]["requirement_sync"]["failed"]
    ctx.db.update_task(tid, status="DELIVERED", current_stage="deliver")
    assert client.post(url + "/requirement-sync").is_success
    ctx.runner.wait_for_idle(tid)
    detail = client.get(url).json()
    assert detail["task"]["status"] == "DELIVERED" and detail["task"]["current_stage"] == "deliver"
    assert not detail["artifacts"]["requirement_sync"]["pending"]
    run = ctx.db.list_step_runs(tid)[0]
    assert "只允许移除" in Path(run["log_path"]).with_suffix(".prompt.md").read_text()
    assert any(e["event_type"] == "REQUIREMENT_SYNC_FAILED" for e in detail["events"])


def test_unsaved_draft_check_and_stale_draft(case):
    client, ctx, tid, ws, url = case
    saved = ws.read_text(ws.plan_path)
    endpoint = url + "/requirement-sync"
    payload = {"plan_content": saved + "\n禁止修改", "plan_hash": requirement_sync.version(saved)}
    assert client.post(endpoint, json={**payload, "check_only": True}).json()["pending"]
    assert ws.read_text(ws.plan_path) == saved
    assert client.post(endpoint, json=payload).is_success
    ctx.runner.wait_for_idle(tid)
    assert "禁止修改" in ws.read_text(ws.plan_path)
    assert client.post(endpoint, json=payload).status_code == 409
    assert ctx.db.get_task(tid)["status"] == "WAIT_PLAN_APPROVAL"


def test_multiple_revisions_revert_and_history_survives_event_window(case):
    client, ctx, tid, ws, url = case
    original = ws.read_text(ws.plan_path)
    ctx.runner.chat_plan(tid, message="增加装箱限制", sync=True)
    ctx.runner.chat_plan(tid, message="恢复初版", fresh_session=True, sync=True)
    assert requirement_sync.version(ws.read_text(ws.plan_path)) == requirement_sync.version(original)
    for i in range(85):
        ctx.db.add_event(tid, "OTHER", str(i))
    assert not client.get(url).json()["artifacts"]["requirement_sync"]["pending"]
    history = client.get(url + "/requirement-sync/history").json()["history"]
    assert len([item for item in history if item["diff"]]) == 2


def test_stop_during_sync_prevents_implement(case, monkeypatch):
    client, ctx, tid, ws, url = case
    before = ws.requirement_path.read_bytes()
    called = []
    def stop(cfg, **kw):
        assert ctx.runner.stop_task(tid)
        return EngineResult(1, "", "mock", "", cancelled=True)
    monkeypatch.setattr("mt_pipeline.runner.run_engine", stop)
    monkeypatch.setattr(ctx.runner, "_stage_implement", lambda *a, **kw: called.append("implement"))
    assert client.post(url + "/approve-plan", json={"extra_instructions": "改为可移除"}).is_success
    ctx.runner.wait_for_idle(tid)
    assert not called and ws.requirement_path.read_bytes() == before
    assert ctx.db.get_task(tid)["status"] == "FAILED"
