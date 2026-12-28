"""用临时仓库、临时任务和 mock 引擎回放人工修订与补测。"""
import json

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.case_revision import CaseChange, CaseDecision, apply_changes
from mt_pipeline.mr_watch import parse_mr_triage_markdown
from mt_pipeline.rework import plan_cases
from mt_pipeline.selftest_progress import load_progress
from mt_pipeline.stage_results import ignore_review_blocker, selftest_blocker, unit_only_blocker
from mt_pipeline.workspace import TaskWorkspace
from tests.test_code_feedback import _init_bare_and_slots, _make_app_cfg
from tests.test_mr_retest import note
from tests.test_review_before_selftest import flow  # noqa: F401
from tests.test_rework import PLAN
from tests.test_session_and_retry_resilience import rework_runner  # noqa: F401

CHANGE = CaseChange(id="2.1", before="只显示匹配项", title="逐单显示 | 数量守恒", reason="保留每个单号")


def test_mr_confirm_before_consuming_selected_comments(tmp_path, monkeypatch):
    _, slot, other = _init_bare_and_slots(tmp_path)
    app = create_app(_make_app_cfg(tmp_path, slot, other))
    ctx = app.state.ctx
    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="82", title="t", project="trade_cloud")
    ws.write_text(ws.plan_path, PLAN)
    ws.write_text(ws.requirement_path, "# 需求\n\n未涉及段落\n")
    original = ws.read_text(ws.plan_path)
    tid = ctx.db.create_task(zentao_id="82", item_type="task", zentao_url="", title="t",
                             project="trade_cloud", selftest_mode="auto_local")["id"]
    item = {"note_id": 12, "decision": "fix", "case_changes": [CHANGE.model_dump()]}
    parsed = parse_mr_triage_markdown("```mr-triage-json\n" + json.dumps({"items": [item]}) + "\n```", [item])
    assert parsed[12]["case_changes"] == item["case_changes"]
    ctx.db.update_task(tid, status="DELIVERED", repo_slot="slot1", repo_path=str(slot), workspace_dir=str(ws.dir),
                       extra_context={"validation_cases": plan_cases(PLAN), "mr_watch": {"enabled": True,
                           "pending_comments": [dict(note(12, []), triage=parsed[12]), note(13, [])]}})
    calls = []
    monkeypatch.setattr(ctx.runner, "fix_mr_comments", lambda _tid, **kw: calls.append(kw))
    client = TestClient(app)
    url = f"/api/tasks/{tid}/mr-watch/fix"
    body = {"note_ids": [12], "retest_ids": ["1.1"], "case_changes": item["case_changes"]}
    for bad in ({"selftest_mode": "unit_only"}, {"note_ids": [12, 14]},
                {"case_changes": [dict(CHANGE.model_dump(), before="已过期")]}):
        assert client.post(url, json={**body, **bad}).status_code == 409
        assert ws.read_text(ws.plan_path) == original
        assert len(ctx.db.get_task(tid)["extra_context"]["mr_watch"]["pending_comments"]) == 2
    assert client.post(url, json=body).status_code == 200
    assert len(calls) == 1 and calls[0]["retest_ids"] == ["1.1", "2.1"]
    task = ctx.db.get_task(tid)
    assert task["extra_context"]["validation_cases"][1]["title"] == CHANGE.title
    assert plan_cases(ws.read_text(ws.plan_path))[1]["title"] == CHANGE.title
    assert CHANGE.title in ws.read_text(ws.requirement_path) and "未涉及段落" in ws.read_text(ws.requirement_path)
    assert selftest_blocker(task) and unit_only_blocker(task)
    event = ctx.db.list_events(tid, types=["CASE_REVISED"])[0]
    assert event["payload"]["changes"] == [CHANGE.model_dump()] and "12" in event["payload"]["source"]


@pytest.mark.parametrize("keep", [False, True])
def test_new_conflict_pauses_until_decision(flow, keep):
    report = "CASE_CHANGES: " + json.dumps([CHANGE.model_dump()])
    assert flow.feedback(report=report) == ["implement"]
    assert flow.task["status"] == "WAIT_REVIEW_DECISION"
    assert ignore_review_blocker(flow.task) and selftest_blocker(flow.task)
    assert flow.extra["validation_cases"][1]["title"] == CHANGE.before
    assert flow.retry("selftest") == []
    flow.runner.decide_cases(flow.tid, CaseDecision(keep_original=keep, changes=[] if keep else [CHANGE]))
    flow.runner.wait_for_idle(flow.tid)
    assert flow.calls == ["build", "review", "selftest", "draft"], flow.task["error_message"]
    expected = CHANGE.before if keep else CHANGE.title
    assert expected in flow.prompts["selftest"] and expected in flow.prompts["review"]
    assert flow.extra["validation_cases"][1]["title"] == expected


def test_failed_test_resume_keeps_unaffected_evidence_and_requires_new_pass(flow, monkeypatch):
    flow.status = {"2.1": "fail"}
    flow.feedback()
    assert flow.extra["selftest_gate"]["failed_ids"] == ["2.1"]
    flow.calls.clear()
    old_engine = flow._engine
    def observe(cfg, **kw):
        if kw["stage"] == "selftest":
            items = load_progress(flow.ws.selftest_progress_path)["items"]
            assert [i["status"] for i in items] == ["pass", "todo", "pass"]
            assert items[1]["title"] == CHANGE.title and not items[1]["evidence"]
        return old_engine(cfg, **kw)
    monkeypatch.setattr("mt_pipeline.runner.run_engine", observe)
    flow.status["2.1"] = "skip"
    flow.runner.decide_cases(flow.tid, CaseDecision(changes=[CHANGE]))
    flow.runner.wait_for_idle(flow.tid)
    assert flow.calls == ["selftest"], flow.task["error_message"]
    assert "2.1" in flow.extra["selftest_gate"]["failed_ids"]
    assert selftest_blocker(flow.task) and unit_only_blocker(flow.task)
    flow.status.clear()
    assert flow.retry("selftest") == ["selftest", "review", "draft"], flow.task["error_message"]
    assert not flow.extra["revision_required"]


def test_changed_code_cannot_reuse_old_results(flow):
    flow.status["2.1"] = "fail"
    flow.feedback()
    flow.write("Order.java", "changed")
    with pytest.raises(ValueError, match="不能沿用"):
        flow.runner.decide_cases(flow.tid, CaseDecision(changes=[CHANGE]))
    assert flow.extra["validation_cases"][1]["title"] == CHANGE.before


def test_manual_revision_cannot_be_excluded_or_ignored(flow):
    apply_changes(flow.runner, flow.task, [CHANGE], "人工返工")
    flow.status["2.1"] = "skip"
    flow.feedback(retest_ids=["1.1"])
    assert "2.1" in flow.tested[0] and "draft" not in flow.calls
    assert selftest_blocker(flow.task)
    assert CHANGE.title in flow.prompts["implement"]
    assert flow.extra["revision_required"] == ["2.1"]


def test_duplicate_confirmation_and_write_failure_leave_last_approved_documents(flow, monkeypatch):
    flow.ws.write_text(flow.ws.requirement_path, "# 需求\n\n不相关正文")
    flow.runner.confirm_rework_cases(flow.tid, [CHANGE], "人工返工")
    docs = [flow.ws.plan_path, flow.ws.requirement_path]
    expected = [p.read_bytes() for p in docs]
    with pytest.raises(ValueError, match="刷新"):
        flow.runner.confirm_rework_cases(flow.tid, [CHANGE], "旧页面")
    second = CHANGE.model_copy(update={"before": CHANGE.title, "title": "最新批准口径"})
    def fail_write(*args):
        raise OSError("写入失败")
    monkeypatch.setattr(flow.db, "mutate_extra_context", fail_write)
    with pytest.raises(OSError):
        flow.runner.confirm_rework_cases(flow.tid, [second], "第二轮")
    assert [p.read_bytes() for p in docs] == expected
    assert flow.extra["validation_cases"][1]["title"] == CHANGE.title


def test_missing_progress_retests_original_scope(flow):
    flow.status["2.1"] = "fail"
    flow.feedback()
    flow.ws.selftest_progress_path.unlink()
    flow.tested.clear()
    flow.status.clear()
    flow.runner.decide_cases(flow.tid, CaseDecision(changes=[CHANGE]))
    flow.runner.wait_for_idle(flow.tid)
    assert flow.tested == [["1.1", "2.1", "3.1"]]


def test_unit_only_requires_explicit_mode_change_on_approval(flow):
    flow.db.update_task(flow.tid, selftest_mode="unit_only")
    assert flow.feedback(report="CASE_CHANGES: " + json.dumps([CHANGE.model_dump()])) == ["implement"]
    with pytest.raises(ValueError, match="切换自测模式"):
        flow.runner.decide_cases(flow.tid, CaseDecision(changes=[CHANGE]))
    flow.runner.decide_cases(flow.tid, CaseDecision(changes=[CHANGE], selftest_mode="auto_local"))
    flow.runner.wait_for_idle(flow.tid)
    assert flow.calls == ["implement", "build", "review", "selftest", "draft"]
