"""后台增量核实和复测选择。只使用临时 Git、SQLite 及模拟的 GitLab 和模型。"""
import json
import shutil
import subprocess
import threading
from pathlib import Path
from unittest.mock import Mock

import pytest

from mt_pipeline import mr_watch, rework, runner as runner_mod
from mt_pipeline.engines import EngineResult
from tests.test_delivery_flow_optimizations import _init_git_repo, _make_runner_env
from tests.test_mr_retest import CASES, note


@pytest.fixture
def batch(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cfg, db, runner, ws, task = _make_runner_env(tmp_path, repo)
    cfg.mr_watch.enabled = True
    tid = task["id"]
    watch = mr_watch.init_mr_watch_state("test/cloud", [dict(iid=42, target="dev", state="opened")],
                                         hostname="test.invalid")
    db.update_task(tid, status="DELIVERED", extra_context=dict(mr_watch=watch, validation_cases=CASES))
    notifier = Mock()
    notifier.send.return_value = (True, "ok")
    poller = mr_watch.MrReviewPoller(cfg, db, runner, notifier)
    monkeypatch.setattr(poller, "_get_self_username", lambda **kw: "dev")
    monkeypatch.setattr(runner, "_notify", Mock())
    pending, calls = [], []

    def fetch(project, mrs, **kwargs):
        return mrs, [c for c in pending if c["note_id"] not in kwargs["seen_note_ids"]]

    def engine(*args, **kw):
        calls.append(kw["prompt"])
        # 无 note_id 的旧版下标必须绑定增量批次。
        output = '```mr-triage-json\n{"items":[{"index":1,"decision":"fix","retest":["2.1"]}]}\n```'
        return EngineResult(exit_code=0, command_display="mock", log_path="mock", output_text=output)

    def add(nid):
        pending.append(dict(note_id=nid, body=f"意见{nid}", author="mock", mr_iid=42, resolvable=True,
                            created_at="2020-01-01T00:00:00Z", mr_target="dev", file_path="Foo.java"))

    def poll():
        poller._poll_background(tid)
        runner.wait_for_idle(tid)

    monkeypatch.setattr(mr_watch, "fetch_mr_review_comments", fetch)
    monkeypatch.setattr(runner_mod, "run_engine", engine)
    return poller, tid, add, poll, calls, ws


@pytest.mark.parametrize("mode", ["legacy", "openspec"])
def test_quiet_incremental_once_and_no_external_writes(batch, monkeypatch, mode):
    poller, tid, add, poll, calls, ws = batch
    db = poller.db
    db.mutate_extra_context(tid, lambda ex: ex.update(planning_mode=mode))
    if mode == "openspec":
        db.update_task(tid, workspace_dir="")
        ws = poller.runner._load_workspace(db.get_task(tid))
        db.update_task(tid, workspace_dir=str(ws.dir))
        assert ws.dir.name == f"mt-{tid}"
    add(101)
    add(102)
    with monkeypatch.context() as patch:
        patch.setattr(mr_watch, "is_within_quiet_window", lambda *a: (True, 9))
        poll()
        assert db.get_task(tid)["extra_context"]["mr_watch"]["waiting_quiet_sec"] == 9 and not calls
    poller.poll_task(tid)  # 手动拉取不额外启动 AI
    assert not calls
    poll()
    assert len(calls) == 1 and "意见101" in calls[0] and "意见102" in calls[0]
    assert "3.4 | 场景3.4" in calls[0]
    poll()  # 漏回第 2 条也不能循环计费
    assert len(calls) == 1
    add(103)
    poll()
    assert len(calls) == 2 and "意见103" in calls[1] and "意见101" not in calls[1] and "意见102" not in calls[1]
    task = db.get_task(tid)
    watch = task["extra_context"]["mr_watch"]
    assert task["status"] == "DELIVERED" and not watch["handled_comments"] and watch["fix_rounds"] == 0
    assert [c.get("triage", {}).get("retest") for c in watch["pending_comments"]] == [["2.1"], None, ["2.1"]]
    assert watch["triage_report_ids"] == [103]
    sync = poller.sync_triage_from_md(tid, ws.read_text(ws.mr_triage_path).replace("2.1", "3.4"))
    assert sync["mr_watch"]["pending_comments"][0]["triage"]["retest"] == ["2.1"]
    assert sync["mr_watch"]["pending_comments"][2]["triage"]["retest"] == ["3.4"]
    assert [r["stage"] for r in db.list_step_runs(tid)] == ["mr_triage", "mr_triage"]
    poller.runner._notify.assert_not_called()
    assert poller.notifier.send.call_count == 2  # 仅原有两批评论到达通知


def test_failed_or_busy_batch_not_rebilled(batch, monkeypatch):
    poller, tid, add, poll, calls, ws = batch
    add(201)
    with monkeypatch.context() as patch:
        patch.setattr(poller.runner, "is_running", lambda tid: True)
        poll()
        assert not calls
    ws.write_text(ws.mr_triage_path, "1. [建议不改] 旧结论")
    with monkeypatch.context() as patch:
        failed = Mock(return_value=EngineResult(exit_code=1, command_display="mock", log_path="mock",
                                                output_text=""))
        patch.setattr(runner_mod, "run_engine", failed)
        poll()
        poll()
        assert failed.call_count == 1
        state = poller.db.get_task(tid)["extra_context"]["mr_watch"]
        assert state["triage_report_ids"] == [] and not state["pending_comments"][0].get("triage")
        assert not poller.sync_triage_from_md(tid, ws.read_text(ws.mr_triage_path))["matched_count"]
    poller.trigger_triage(tid, sync=True)
    assert len(calls) == 1
    assert poller.db.get_task(tid)["extra_context"]["mr_watch"]["pending_comments"][0]["triage"]["decision"] == "fix"


def test_arrival_during_triage_is_queued(batch, monkeypatch):
    poller, tid, add, poll, calls, ws = batch
    started, release = threading.Event(), threading.Event()
    original = runner_mod.run_engine

    def engine(*a, **kw):
        started.set()
        assert release.wait(5)
        return original(*a, **kw)

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    add(301)
    poller._poll_background(tid)
    try:
        assert started.wait(5)
        add(302)
        poller._poll_background(tid)
        with pytest.raises(mr_watch.MrWatchError, match="执行中"):
            poller.trigger_batch_fix(tid)
    finally:
        release.set()
        poller.runner.wait_for_idle(tid)
    assert len(calls) == 1
    poll()
    assert len(calls) == 2 and "意见302" in calls[1] and "意见301" not in calls[1]


def test_budget_and_fetch_errors_block_ai(batch, monkeypatch):
    poller, tid, add, poll, calls, ws = batch
    add(401)
    poller.poll_task(tid)
    with monkeypatch.context() as patch:
        patch.setattr(mr_watch, "fetch_mr_review_comments", Mock(side_effect=OSError("offline")))
        poll()
        assert not calls
    poller.db.mutate_extra_context(tid, lambda ex: ex.update(max_task_cost_usd_override=1))
    poller.db.add_task_cost(tid, 2)
    poll()
    assert not calls and poller.db.get_task(tid)["extra_context"]["mr_watch"]["escalated"]


@pytest.mark.parametrize("manual", [False, True])
def test_impact_extends_selection_and_unknown_never_narrows(manual):
    task = dict(extra_context=dict(validation_cases=CASES + [{"id": "4.1"}], selftest_gate=dict(failed_ids=["3.4"]),
                                   revision_required=["2.1"]))
    result = dict(scope="local", ids=["3.8"], reason="校验")
    plan = rework.mr_retest_plan([note(1, ["2.1"])], task)
    plan["manual"] = manual
    policy = rework.apply_mr_retest(result, plan, ["2.1"] if manual else plan["ids"])
    assert set(policy["ids"]) == {"1.1", "2.1", "3.4", "3.8"}
    assert ("人工调整" if manual else "AI 推荐") in policy["reason"]
    all_cases = rework.apply_mr_retest(result, plan, ["1.1", "2.1", "3.4", "3.8", "4.1"])
    assert all_cases["scope"] == "full" and not all_cases["ids"]
    for invalid in [None, ["9.9"], "ALL"]:
        plan = rework.mr_retest_plan([note(1, ["3.8"]), note(2, invalid)], task)
        assert "3.8" in plan["ids"] and plan["uncertain"] == [2]
        policy = rework.apply_mr_retest(result, plan, plan["ids"])
        assert policy["scope"] == "full" and not policy["ids"]
    assert not rework.merge_scope(dict(scope="full"), result).get("ids")


@pytest.mark.skipif(not shutil.which("node"), reason="需要 node")
def test_picker_refresh_preserves_only_manual_edits():
    script = Path("web/static/pick-list.js").read_text() + "\nconst cases=" + json.dumps(CASES) + ";\n"
    script += """
const assert = require('node:assert/strict'), id = 'mr-retest-14-101';
const esc = text => String(text).replaceAll('<', '&lt;');
const document = {getElementById: () => ({querySelector: () => ({}), querySelectorAll: () => []})};
const show = (triage, extra={}) => mrRetestPicker(id, cases, [{note_id:101,triage}], extra, false);
assert.match(show(null), /待核实/);
assert.equal(mrRetestPayload(id), undefined);
const first = show({retest:['2.1']});
assert.match(first, /AI 推荐 2\\/4/);
assert(!first.includes(' open '));
assert.deepEqual(pickLists[id].picked, ['1.1','2.1']);
changeMrRetest(id, 'set', 1, false);
changeMrRetest(id, 'set', 3, true);
show({retest:['2.1','3.4']});
assert.deepEqual(mrRetestPayload(id), ['1.1','3.4','3.8']);
changeMrRetest(id, 'reset');
assert.equal(mrRetestPayload(id), undefined);
assert.deepEqual(pickLists[id].picked, ['1.1','2.1','3.4']);
changeMrRetest(id, 'all');
assert.deepEqual(mrRetestPayload(id), cases.map(c=>c.id));
changeMrRetest(id, 'reset');
show({retest:[]}, {revision_required:['2.1'],selftest_gate:{failed_ids:['3.8']}});
assert.deepEqual(pickLists[id].picked, ['1.1','2.1','3.8']);
"""
    subprocess.run(["node", "-e", script], check=True, timeout=10)
