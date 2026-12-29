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


@pytest.mark.parametrize("auto", [False, True])
def test_mr_confirm_before_consuming_selected_comments(tmp_path, monkeypatch, auto):
    _, slot, other = _init_bare_and_slots(tmp_path)
    app = create_app(_make_app_cfg(tmp_path, slot, other))
    ctx = app.state.ctx
    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="82", title="t", project="trade_cloud")
    ws.write_text(ws.plan_path, PLAN)
    ws.write_text(ws.requirement_path, "# 需求\n\n未涉及段落\n")
    original = ws.read_text(ws.plan_path)
    tid = ctx.db.create_task(zentao_id="82", item_type="task", zentao_url="", title="t",
                             project="trade_cloud", selftest_mode="auto_local")["id"]
    change = CHANGE.model_copy(update={"title": CHANGE.before + "；补测：逐行核对筛选结果"}) if auto else CHANGE
    suggestion = change.model_dump()
    if auto:
        suggestion.update(kind="coverage", scenario="筛选")
    item = {"note_id": 12, "decision": "fix", "case_changes": [suggestion]}
    parsed = parse_mr_triage_markdown("```mr-triage-json\n" + json.dumps({"items": [item]}) + "\n```", [item])
    assert parsed[12]["case_changes"] == item["case_changes"]
    ctx.db.update_task(tid, status="DELIVERED", repo_slot="slot1", repo_path=str(slot), workspace_dir=str(ws.dir),
                       extra_context={"validation_cases": plan_cases(PLAN), "mr_watch": {"enabled": True,
                           "pending_comments": [dict(note(12, []), triage=parsed[12]), note(13, [])]}})
    calls = []
    monkeypatch.setattr(ctx.runner, "fix_mr_comments", lambda _tid, **kw: calls.append(kw))
    client = TestClient(app)
    url = f"/api/tasks/{tid}/mr-watch/fix"
    field = "auto_case_changes" if auto else "case_changes"
    body = {"note_ids": [12], "retest_ids": [] if auto else ["1.1"], field: [change.model_dump()]}
    if auto:
        for bad in [{"auto_case_changes": [CHANGE.model_dump()]}, {"case_changes": [change.model_dump()]}]:
            assert client.post(url, json={**body, **bad}).status_code == 409
    for bad in ({"selftest_mode": "unit_only"}, {"note_ids": [12, 14]},
                {field: [dict(change.model_dump(), before="已过期")]}):
        assert client.post(url, json={**body, **bad}).status_code == 409
        assert ws.read_text(ws.plan_path) == original
        assert len(ctx.db.get_task(tid)["extra_context"]["mr_watch"]["pending_comments"]) == 2
    assert client.post(url, json=body).status_code == 200
    assert len(calls) == 1 and calls[0]["retest_ids"] == ["1.1", "2.1"]
    task = ctx.db.get_task(tid)
    assert "2.1" in calls[0]["mr_retest"]["required"]
    assert task["extra_context"]["validation_cases"][1]["title"] == change.title
    assert plan_cases(ws.read_text(ws.plan_path))[1]["title"] == change.title
    assert change.title in ws.read_text(ws.requirement_path) and "未涉及段落" in ws.read_text(ws.requirement_path)
    assert selftest_blocker(task) and unit_only_blocker(task)
    event = ctx.db.list_events(tid, types=["CASE_REVISED"])[0]
    assert event["payload"]["changes"] == [change.model_dump()] and "12" in event["payload"]["source"]
    assert ("AI 自动补测" in event["payload"]["source"]) == auto


def test_supplement_must_match_all_selected_comments():
    from mt_pipeline.case_revision import mr_supplements

    cases = plan_cases(PLAN)
    change = dict(CHANGE.model_dump(), kind="coverage", scenario="筛选", title=CHANGE.before + "；补测：逐行核对")
    first = dict(note_id=12, decision="fix", case_changes=[change])
    second = dict(first, note_id=13)
    for delta in [
        dict(case_changes=[dict(change, title="跳过原有校验")]),
        dict(case_changes=[dict(change, before="旧版")]),
        dict(case_changes=[dict(change, scenario="其他入口")]),
        dict(case_changes=[dict(change, question="是否改为全部展示？")]),
        dict(case_changes=[dict(change, title=CHANGE.before + "；补测：其他断言")]),
        dict(case_changes=[dict(change, kind="decision")]),
        dict(decision="ask_product"), dict(decision="partial_ask"), dict(decision="wontfix"),
        dict(product_question="需产品确认"),
    ]:
        rows = [first, {**second, **delta}]
        parsed = parse_mr_triage_markdown("```mr-triage-json\n" + json.dumps(rows) + "\n```", rows)
        assert set(parsed) == {12, 13} and parsed[13]["case_changes"]
        assert not mr_supplements([dict(triage=tr) for tr in parsed.values()], cases)
        same = [dict(triage=parsed[12])] * 2
        assert mr_supplements(same, cases)["2.1"].title == change["title"]


def test_mr_revision_groups_and_submission():
    import shutil
    import subprocess
    if not shutil.which("node"):
        pytest.skip("需要 Node 验证控制台")
    script = r"""
const fs = require('fs'), vm = require('vm'), assert = require('node:assert/strict');
const esc = s => String(s).replaceAll('<','&lt;').replaceAll('"','&quot;');
let checked = [];
const document = {querySelectorAll(sel) { return sel.includes('mr-revision-choice') ? checked : []; }};
vm.runInThisContext(fs.readFileSync('web/static/case-revision.js','utf8'));
const cases = [{id:'1.15',scenario:'入库单页修改配货数量，取消包装后保存',title:'应拒绝'},
               {id:'1.16',scenario:'配货包装页修改配货数量，待发货时保存',title:'不产生少货'}];
const edits = cases.map(c=>({id:c.id, before:c.title, title:'原数量也应拒绝', reason:'原方案排除原数量保存'}));
const comment = (id, rows)=>({note_id:id,triage:{decision:'fix',duplicate_of:id===2?'1':'',case_changes:rows}});
const group = (a,b=a) => mrRevisionGroups(cases,[comment(1,a),comment(2,b)],16);
const legacy = group(edits);
vm.runInThisContext(fs.readFileSync('web/static/pick-list.js','utf8'));
const app = fs.readFileSync('web/static/app.js','utf8');
vm.runInThisContext(app.slice(app.indexOf('function mrRetestListId('),app.indexOf('function selectMrCommentsPreset(')));
const isMrCommentChecked=()=>true;
const render = rows => mrRetestHtml({id:16,extra_context:{validation_cases:cases}},
  {pending_comments:[comment(1,rows),comment(2,rows)]});
assert(render(edits).includes('手动调整验收标准'));
assert.equal(render(edits).match(/class="mr-revision-choice"/g).length,1);
assert.equal(legacy.length,1);
assert.equal(legacy[0].rows.length,2);
assert(!legacy[0].checked);
const question='在修改配货数量弹窗里，非待装箱时原数量保存也要拒绝吗？';
const decisions = edits.map(c=>({...c,question}));
const g = group(decisions);
assert.equal(g.length,1);
assert(!g[0].checked);
assert(mrRevisionEditor(g).includes('<b>'+question+'</b>'));
revisionDrafts.set(g[0].key,{checked:true});
assert(group(decisions)[0].checked);
assert(!mrRevisionGroups(cases,[comment(1,decisions)],16)[0].checked);
const coverage=[{...edits[0],kind:'coverage',scenario:cases[0].scenario,title:'应拒绝；补测：<结果>'}];
const auto = group(coverage);
assert(render(coverage).includes('AI 已选补测'));
assert(pickLists['mr-retest-16-1_2'].required.has('1.15'));
assert(auto[0].auto && auto[0].checked && auto[0].rows.length===1);
assert(!mrRevisionEditor(auto).includes('<结果>'));
revisionDrafts.set(auto[0].key,{checked:false});
assert(!group(coverage)[0].checked);
assert(render(coverage).includes('已取消补测建议'));
assert(!pickLists['mr-retest-16-1_2'].required.has('1.15'));
assert(group(coverage,edits)[0].conflict);
assert(group([{...coverage[0],scenario:'其他入口'}])[0].conflict);
assert(!group([{...coverage[0],title:'放宽'}])[0].auto);
checked=[{dataset:{auto:'true',changes:JSON.stringify(auto[0].rows.map(r=>r.change))}}];
assert.equal(mrRevisionPayload().auto_case_changes.length,1);
assert.equal(mrRevisionPayload().case_changes.length,0);
checked=[];
assert.equal(mrRevisionPayload().auto_case_changes.length,0);
"""
    subprocess.run(["node", "-e", script], check=True, timeout=10)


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
