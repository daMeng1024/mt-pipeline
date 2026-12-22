"""验收负责人及正式上线门禁。所有外部调用使用替身。"""
import pytest
from fastapi.testclient import TestClient

from mt_pipeline import acceptance_policy as policy
from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig
from mt_pipeline.product_qa import ProductQAError


@pytest.fixture
def env(tmp_path, monkeypatch):
    cfg = AppConfig(
        paths={"db_path": str(tmp_path / "db"), "log_dir": str(tmp_path / "logs"),
               "agent_workspace_root": str(tmp_path)},
        notifications={"enabled": False}, mr_watch={"enabled": False},
        product_qa={"enabled": False, "dingtalk_base_id": "b", "dingtalk_table_id": "t",
                    "field_task_desc": "desc", "field_tester_user": "tester"},
        master_release={"enabled": False, "state_file": str(tmp_path / "release.json")},
    )
    app = create_app(cfg)
    ctx = app.state.ctx
    cfg.product_qa.enabled = True
    monkeypatch.setattr(policy, "get_self_dingtalk_info", lambda _: {"user_id": "me"})
    monkeypatch.setattr(policy, "find_project_records", lambda _, zid: [row(zid, "me")])
    task = ctx.db.create_task(zentao_id="19053", item_type="task", zentao_url="", title="配货包装", project="trade")
    tid = task["id"]
    ctx.db.update_task(tid, status="DELIVERED", current_stage="deliver", workspace_dir=str(tmp_path))
    return TestClient(app), ctx, tid


def row(zid, *ids):
    return {"cells": {"desc": f"task-{zid}", "tester": [{"userId": uid} for uid in ids]}}


@pytest.mark.parametrize("rows,mode", [
    ([row("19053", "other", "me")], "required"),
    ([row("119053", "me"), row("19053", "other")], "optional"),
    ([row("190530", "me")], "unknown"),
    ([row("19053")], "unknown"),
    ([row("19053", "me"), row("19053", "other")], "unknown"),
    ([], "unknown"),
])
def test_exact_project_tester(env, monkeypatch, rows, mode):
    client, ctx, tid = env
    monkeypatch.setattr(policy, "find_project_records", lambda *_: rows)
    assert client.get(f"/api/tasks/{tid}/acceptance/policy").json() == {"mode": mode}


class ReachedGitLab(Exception):
    pass


def stop_at_gitlab():
    raise ReachedGitLab


def finish(ctx, tid, stage="acceptance", status="SUCCESS", engine="claude"):
    rid = ctx.db.create_step_run(task_id=tid, stage=stage, engine=engine)
    if status != "RUNNING":
        ctx.db.finish_step_run(rid, status=status, exit_code=int(status != "SUCCESS"))
    return rid


def test_required_manual_automatic_release_and_redelivery(env, monkeypatch):
    client, ctx, tid = env
    coordinator = ctx.master_release
    monkeypatch.setattr(coordinator.gitlab, "get_current_username", stop_at_gitlab)
    for path in [f"/api/tasks/{tid}/master-release", "/api/master-release/19053"]:
        response = client.post(path, json={"notify_control_group": False}).json()
        assert not response["ok"] and "验收" in response["blocked_reason"]
    with pytest.raises(ReachedGitLab):
        coordinator.execute_release(zentao_id="19053", dry_run=True)
    for status in ("FAILED", "RUNNING"):
        finish(ctx, tid, status=status)
        assert not coordinator.execute_release(zentao_id="19053", trigger_source="通知群").ok
    finish(ctx, tid, engine="mock")
    assert not coordinator.execute_release(zentao_id="19053").ok
    finish(ctx, tid)
    assert client.get(f"/api/tasks/{tid}").json()["acceptance_passed"]
    assert not coordinator.execute_release(zentao_id="19053").ok
    finish(ctx, tid, status="FAILED")
    assert not coordinator.execute_release(zentao_id="19053").ok
    finish(ctx, tid)
    finish(ctx, tid, stage="deliver")
    assert not client.get(f"/api/tasks/{tid}").json()["acceptance_passed"]
    assert not coordinator.execute_release(zentao_id="19053").ok


def test_optional_and_unknown_do_not_block_and_release_rechecks(env, monkeypatch):
    client, ctx, tid = env
    coordinator = ctx.master_release
    monkeypatch.setattr(coordinator.gitlab, "get_current_username", stop_at_gitlab)
    assert client.get(f"/api/tasks/{tid}/acceptance/policy").json()["mode"] == "required"
    monkeypatch.setattr(policy, "find_project_records", lambda *_: [row("19053", "other")])
    finish(ctx, tid, status="FAILED")
    with pytest.raises(ReachedGitLab):
        coordinator.execute_release(zentao_id="19053")

    def offline(*args):
        raise ProductQAError("offline")

    monkeypatch.setattr(policy, "find_project_records", offline)
    assert client.get(f"/api/tasks/{tid}/acceptance/policy").json()["mode"] == "unknown"
    with pytest.raises(ReachedGitLab):
        coordinator.execute_release(zentao_id="19053")


def test_finished_task_has_no_retroactive_gate(env, monkeypatch):
    client, ctx, tid = env
    ctx.db.update_task(tid, extra_context={"mr_watch": {"mrs": [{"target": "master", "state": "merged"}]}})
    monkeypatch.setattr(policy, "find_project_records", lambda *_: pytest.fail("完结任务不查表"))
    monkeypatch.setattr(ctx.master_release.gitlab, "get_current_username", stop_at_gitlab)
    assert client.get(f"/api/tasks/{tid}/acceptance/policy").json()["mode"] == "completed"
    assert client.post(f"/api/tasks/{tid}/acceptance", json={"deployed": True}).status_code == 409
    with pytest.raises(ReachedGitLab):
        ctx.master_release.execute_release(zentao_id="19053")



def test_uncertain_note_is_only_verified_and_never_resent(env, monkeypatch, tmp_path):
    from mt_pipeline import acceptance_confirmation as confirm
    from mt_pipeline.workspace import TaskWorkspace

    client, ctx, tid = env
    ws = TaskWorkspace(tmp_path, tmp_path)
    rid = finish(ctx, tid)
    ws.write_text(ws.acceptance_path, f"# 测试环境验收 · 第 {rid} 次执行\n\n验收结论：通过\n已核对")
    task = ctx.db.get_task(tid)
    view = confirm.current_confirmation(ctx.db, task)
    request = confirm.ConfirmAcceptanceRequest(confirmed=True, run_id=rid, report_hash=view["report_hash"],
                                              attachment_hash=view["attachment"]["sha256"])
    calls = []
    ctx.config.paths.zentao_api_script = str(tmp_path / "zentao_api.py")
    (tmp_path / "zentao_api.py").touch()
    monkeypatch.setattr(confirm, "_build_deliver_env", lambda _: {
        "ZENTAO_URL": "https://example.invalid/zentao", "ZENTAO_ACCOUNT": "dummy", "ZENTAO_PASSWORD": "dummy"})
    verified = False

    def invoke(config, env, mode, **payload):
        calls.append(mode)
        return mode == "verify" and verified

    monkeypatch.setattr(confirm, "_zentao", invoke)
    monkeypatch.setattr(ctx.master_release.gitlab, "get_current_username", lambda: pytest.fail("不得进入上线"))
    ctx.master_release._zentao_fetcher = lambda *a, **kw: {}
    path = f"/api/tasks/{tid}/acceptance/confirm"
    for _ in range(2):
        assert client.post(path, json=request.model_dump()).status_code == 202
        ctx.runner.wait_for_idle(tid, 5)
        assert ctx.db.latest_acceptance_note(tid)["status"] == "unverified"
    assert calls == ["send"]
    assert not ctx.master_release.execute_release(zentao_id="19053").ok
    def retry(link):
        confirm.send_verified_note(ctx.config, ctx.db, task, request,
            lambda *a, **kw: {"actions": [{"action": "commented", "comment": view["note_html"] + link}]})

    with pytest.raises(confirm.ConfirmationError):
        retry("")
    with pytest.raises(confirm.ConfirmationError):
        retry(f'<a href="https://other.invalid/file-download-1.html">acceptance-{rid}.md</a>')
    assert calls == ["send"]
    link = f'<a href="/zentao/file-download-42.html">acceptance-{rid}.md</a>'
    with pytest.raises(confirm.ConfirmationError):
        retry(link)
    assert ctx.db.latest_acceptance_note(tid)["status"] == "unverified"
    verified = True
    retry(link)
    assert ctx.db.latest_acceptance_note(tid)["status"] == "sent"
    assert calls == ["send", "verify", "verify"]
    ws.write_text(ws.acceptance_path, ws.read_text(ws.acceptance_path) + "\n修改后")
    assert not confirm.current_confirmation(ctx.db, task)
    assert not ctx.master_release.execute_release(zentao_id="19053").ok


def test_confirmation_rechecks_role_before_writing(env, tmp_path, monkeypatch):
    from mt_pipeline import acceptance_confirmation as confirm
    from mt_pipeline.workspace import TaskWorkspace

    client, ctx, tid = env
    rid = finish(ctx, tid)
    ws = TaskWorkspace(tmp_path, tmp_path)
    ws.write_text(ws.acceptance_path, f"# 测试环境验收 · 第 {rid} 次执行\n\n验收结论：通过\n已核对")
    view = confirm.current_confirmation(ctx.db, ctx.db.get_task(tid))
    monkeypatch.setattr(policy, "find_project_records", lambda *_: [row("19053", "someone")])
    monkeypatch.setattr("mt_pipeline.master_release.send_verified_note", lambda *a: pytest.fail("选测不得写备注"))
    monkeypatch.setattr(ctx.master_release.gitlab, "get_current_username", lambda: pytest.fail("不得进入上线"))
    assert client.post(f"/api/tasks/{tid}/acceptance/confirm", json={
        "confirmed": True, "run_id": rid, "report_hash": view["report_hash"],
        "attachment_hash": view["attachment"]["sha256"]}).status_code == 202
    ctx.runner.wait_for_idle(tid, 5)
    last = ctx.db.list_step_runs(tid)[0]
    assert last["status"] == "FAILED" and "未核实" in last["summary"]
