"""按 MR 意见返工时只复测受影响的场景，说不清范围时完整回归。"""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import mt_pipeline.runner as runner_mod
from mt_pipeline.app import create_app
from mt_pipeline.engines import EngineResult
from mt_pipeline.mr_watch import parse_mr_triage_markdown
from mt_pipeline.prompts import build_mr_triage_prompt, build_retest_context
from mt_pipeline.rework import selected_cases, suggest_retest
from mt_pipeline.workspace import TaskWorkspace
from tests.test_code_feedback import _init_bare_and_slots, _make_app_cfg
from tests.test_delivery_flow_optimizations import _init_git_repo, _make_runner_env

CASES = [{"id": i, "scenario": f"场景{i}", "title": "预期"} for i in ("1.1", "2.1", "3.4", "3.8")]


def note(nid, retest, decision="fix"):
    return {"note_id": nid, "body": "意见", "author": "审核人", "resolvable": True,
            "triage": {"decision": decision, "summary": "属实", "retest": retest}}


@pytest.mark.parametrize("comments, failed, expected", [
    ([note(1, ["3.8", "3.4"]), note(2, [])], [], ["1.1", "3.4", "3.8"]),
    ([note(1, [])], [], ["1.1"]),                         # 只删测试文件，仍跑主流程
    ([note(1, ["3.4"])], ["2.1"], ["1.1", "2.1", "3.4"]),  # 上次失败的一并复测
    ([note(1, ["3.4"]), note(2, None)], [], ["1.1", "3.4"]),  # 不确定项单独标记，保留已知建议
    ([note(1, ["3.4", "9.9"])], [], ["1.1", "3.4"]),
    ([note(1, ["3.4"]), {"note_id": 2}], [], ["1.1", "3.4"]),
    ([], [], []),
])
def test_suggestion_is_same_on_server_and_page(comments, failed, expected):
    task = {"extra_context": {"validation_cases": CASES, "selftest_gate": {"failed_ids": failed}}}
    assert suggest_retest(comments, task) == expected
    if node := shutil.which("node"):
        script = Path("web/static/pick-list.js").read_text(encoding="utf-8") + (
            f"\nconsole.log(JSON.stringify(suggestedRetestIds({json.dumps(comments)}, {json.dumps(CASES)}, {json.dumps(failed)})))")
        out = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=20)
        assert json.loads(out.stdout) == expected


def test_triage_asks_for_and_parses_case_ids(tmp_path):
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cfg, db, _runner, ws, task = _make_runner_env(tmp_path, repo)
    ws.write_text(ws.plan_path, "# 方案\n" + "原文" * 2000 + "\n本单不处理原数量保存\n| 3.8 | 场景3.8 | 预期 |\n")
    ws.write_text(ws.requirement_path, "# 需求\n仅限修改配货数量弹窗")
    db.update_task(task["id"], extra_context={"validation_cases": CASES})
    prompt = build_mr_triage_prompt(config=cfg, task=db.get_task(task["id"]), workspace=ws, repo_path=repo,
                                    comments_text="1. 意见", diff_bundle="")
    assert "3.8 | 场景3.8" in prompt and '"retest": ["2.1", "3.4"]' in prompt
    assert "本单不处理原数量保存" in prompt and "仅限修改配货数量弹窗" in prompt
    assert "原值提交" in prompt and "coverage" in prompt and prompt.count("3.8 | 场景3.8") == 1
    items = [{"note_id": 1, "decision": "fix", "retest": ["3.4"]}, {"note_id": 2, "decision": "fix", "retest": "ALL"},
             {"note_id": 3, "decision": "fix"}]
    parsed = parse_mr_triage_markdown(f"```mr-triage-json\n{json.dumps({'items': items})}\n```",
                                      [{"note_id": i} for i in (1, 2, 3)])
    assert [parsed[i]["retest"] for i in (1, 2, 3)] == [["3.4"], None, None]


@pytest.mark.parametrize("body, expected", [
    ({}, ["1.1", "3.4"]),                       # 钉钉和旧页面不传，采用核实建议
    ({"retest_ids": ["3.8"]}, ["3.8"]),         # 人工改过
    ({"retest_ids": []}, []),                   # 人工清空，由系统判断
    ({"retest_ids": ["9.9"]}, None),            # 编号不存在，不能启动
])
def test_fix_api_uses_suggestion_or_manual_choice(tmp_path, monkeypatch, body, expected):
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    app = create_app(_make_app_cfg(tmp_path, slot1, slot2))
    ctx = app.state.ctx
    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="20394", title="t", project="trade_cloud")
    tid = ctx.db.create_task(zentao_id="20394", item_type="bug", zentao_url="", title="t",
                             project="trade_cloud", selftest_mode="auto_local")["id"]
    ctx.db.update_task(tid, status="DELIVERED", repo_slot="slot1", repo_path=str(slot1), workspace_dir=str(ws.dir),
                       extra_context={"validation_cases": CASES, "mr_watch": {
                           "enabled": True, "pending_comments": [note(1, ["3.4"]), note(2, None, "wontfix")]}})
    sent = []
    monkeypatch.setattr(ctx.runner, "fix_mr_comments", lambda _tid, **kw: sent.append(kw["retest_ids"]))
    res = TestClient(app).post(f"/api/tasks/{tid}/mr-watch/fix", json=body)
    pending = ctx.db.get_task(tid)["extra_context"]["mr_watch"]["pending_comments"]
    if expected is None:
        assert res.status_code == 400 and sent == [] and len(pending) == 2
    else:
        assert res.status_code == 200 and sent == [expected] and res.json()["retest_ids"] == expected


@pytest.mark.parametrize("ids", [["1.1", "3.4"], []])
def test_mr_selection_cannot_override_risky_changes_or_missing_baseline(tmp_path, monkeypatch, ids):
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _cfg, db, runner, ws, task = _make_runner_env(tmp_path, repo)
    ws.write_text(ws.plan_path, "# 方案\n")
    # 自测记录来自交付前的旧提交，指纹必然对不上
    db.update_task(task["id"], extra_context={
        "validation_cases": CASES, "selftest_gate": {"status": "pass", "detail": "通过", "fingerprint": "交付前", "failed_ids": []}})

    def engine(*_a, **_kw):
        (repo / "Stock.java").write_text("class Stock { int stock = 1; }\n")
        return EngineResult(exit_code=0, command_display="x", log_path=str(tmp_path / "i.log"),
                            output_text="已改\nRETEST_CASES: ALL\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: 新预建单")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    monkeypatch.setattr(runner, "_continue_from_build_test", lambda *_a, **_kw: None)
    runner.fix_mr_comments(task["id"], comments_text="提交绕过数量校验", note_ids=[1], retest_ids=ids, sync=True,
                           mr_retest=dict(manual=bool(ids), required=["1.1"], uncertain=[]))
    after = db.get_task(task["id"])
    assert after["status"] != "FAILED", after["error_message"]
    policy = after["extra_context"]["retest"]
    text = build_retest_context(after, resume=False)
    assert policy["scope"] == "full" and selected_cases(after) == CASES and "完整回归" in text
