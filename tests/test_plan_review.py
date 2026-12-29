"""方案复核：两家并行只读挑问题，作者核实改稿，拿不准的留给用户。不调用真实 AI。"""

import json
import threading

import pytest
from fastapi.testclient import TestClient

from mt_pipeline import plan_review, requirement_sync
from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig, PlanReviewConfig, StageEngineConfig
from mt_pipeline.engines import EngineResult
from mt_pipeline.workspace import TaskWorkspace
from tests.test_pipeline_enhancements import _init_git_repo, _make_test_config

DRAFT = "# 方案\n\n初稿内容，修改 Foo.java 的保存逻辑。\n\n## 自测验证清单\n| 编号 | 场景 | 操作与预期 |\n|---|---|---|\n| 1.1 | 主流程 | 保存成功 |\n\nTARGET_PROJECTS: trade_cloud"
FINAL = DRAFT.replace("初稿内容", "最终版，加锁后重新查询状态")
CHAT = "<!-- CHAT_REPLY_START -->\n{}\n<!-- CHAT_REPLY_END -->\n"


def block(key, rows):
    return f"```plan-review-json\n{json.dumps({key: rows}, ensure_ascii=False)}\n```\n"


def finding(title, level="P1"):
    return {"level": level, "title": title, "evidence": "Foo.java:12", "scenario": "两人同时保存", "suggestion": "加锁后重查"}


class Engines:
    """按引擎返回预设内容，并记录每次调用。"""

    def __init__(self):
        self.calls = []
        self.codex = block("findings", [finding("并发会覆盖"), finding("漏了导出入口")])
        self.agy = block("findings", [finding("旧数据缺字段", "P2")])
        self.revise = block("decisions", [
            {"id": "Codex-1", "result": "adopted", "reason": "Foo.java:12 确实没有重查"},
            {"id": "Codex-2", "result": "rejected", "reason": "Export.java:8 已复用同一条件"},
            {"id": "AGY-1", "result": "ask_user", "kind": "business", "question": "旧数据缺字段时是否兼容？",
             "reason": "需求未定历史数据范围，建议兼容以免老单无法操作"},
        ]) + CHAT.format("最终版说明") + FINAL
        self.hook = lambda cfg, kw: None

    def __call__(self, cfg, **kw):
        revising = kw["stage"] == "analyze" and "## 复核意见" in kw["prompt"]
        self.calls.append({"engine": cfg.engine, "stage": kw["stage"], "revising": revising,
                           "readonly": cfg.readonly, "sid": kw.get("resume_session_id"), "prompt": kw["prompt"]})
        hooked = self.hook(cfg, kw)
        if hooked is not None:
            return hooked
        if kw["stage"] == plan_review.STAGE:
            text = getattr(self, cfg.engine)
        elif revising:
            text = self.revise
        elif kw["stage"] == "analyze":
            text = CHAT.format("初稿说明") + DRAFT
        else:
            text = "# 解读\n```mermaid\nflowchart TD\nA --> B\n```"
        if isinstance(text, EngineResult):
            return text
        return EngineResult(0, text, cfg.engine, "", session_id=f"{cfg.engine}-{kw['stage']}")

    def stages(self):
        return [(c["engine"], "revise" if c["revising"] else c["stage"]) for c in self.calls if c["stage"] != "clarify"]


def failed(message="quota exceeded"):
    return EngineResult(1, "", "x", "", error_summary=message)


@pytest.fixture
def case(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cfg = _make_test_config(tmp_path, repo)
    cfg.engines["analyze"] = StageEngineConfig(engine="claude")
    cfg.plan_review = PlanReviewConfig(reviewers=[
        StageEngineConfig(engine=e, readonly=False) for e in ("codex", "agy", "claude")
    ])
    engines = Engines()
    monkeypatch.setattr("mt_pipeline.runner.run_engine", engines)
    app = create_app(cfg)
    ctx = app.state.ctx
    ctx.runner.model_catalog = None
    client = TestClient(app)
    tid = client.post("/api/tasks", json={
        "zentao_ref": "bug-20001", "manual_title": "保存校验", "project": "trade_cloud",
        "skip_zentao_fetch": True, "auto_start": False,
    }).json()["task"]["id"]

    def plan():
        ctx.runner.start_to_plan_gate(tid, sync=True)
        return client.get(f"/api/tasks/{tid}").json()

    return client, ctx, tid, engines, plan


def results(detail):
    return {i["id"]: i["result"] for i in detail["artifacts"]["plan_review"]["items"]}


def test_first_plan_is_reviewed_and_user_only_sees_final_version(case):
    client, ctx, tid, engines, plan = case
    notices = []
    ctx.runner._notify = lambda _tid, text: notices.append(text)
    detail = plan()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    order = engines.stages()
    assert order[0] == ("claude", "analyze") and order[-1] == ("claude", "revise")
    assert sorted(order[1:-1]) == [("agy", "plan_review"), ("codex", "plan_review")]
    # 配置里误写成可写也必须只读，改稿在原方案会话里进行。
    assert all(c["readonly"] for c in engines.calls)
    assert engines.calls[-1]["sid"] == "claude-analyze"
    assert "最终版，加锁后重新查询状态" in detail["artifacts"]["plan_md"]
    assert results(detail) == {"Codex-1": "adopted", "Codex-2": "rejected", "AGY-1": "ask_user"}
    messages = [m["content"] for m in detail["messages"] if m["stage"] == "analyze"]
    assert len(messages) == 1 and "最终版说明" in messages[0] and "初稿说明" not in messages[0]
    gate = [n for n in notices if "闸门A" in n]
    assert len(gate) == 1 and "AGY-1 旧数据缺字段" in gate[0] and "初稿说明" not in gate[0]
    # 首版改稿不算「方案变更」，不会多触发一次需求解读同步。
    assert not detail["artifacts"]["requirement_sync"]["pending"]
    assert detail["artifacts"]["plan_review"]["plan_hash"] == detail["artifacts"]["requirement_sync"]["plan_hash"]
    assert set(detail["task"]["session_map"]) <= {"clarify", "analyze"}
    page = client.get(f"/api/tasks/{tid}/docs/plan_review?raw=true")
    assert page.status_code == 200 and "Export.java:8" in page.text
    assert all(r["status"] == "SUCCESS" for r in detail["step_runs"])


def test_reviewers_run_in_parallel(case):
    *_, engines, plan = case
    barrier = threading.Barrier(2, timeout=5)

    def meet(cfg, kw):
        if kw["stage"] == plan_review.STAGE:
            barrier.wait()
    engines.hook = meet
    assert all(r["status"] == "ok" for r in plan()["artifacts"]["plan_review"]["reviewers"])


def test_no_findings_skips_revision(case):
    *_, engines, plan = case
    engines.codex = engines.agy = block("findings", [])
    detail = plan()
    assert ("claude", "revise") not in engines.stages()
    assert "初稿内容" in detail["artifacts"]["plan_md"]
    assert "没有挑出问题" in detail["messages"][-1]["content"]


def test_one_reviewer_down_still_uses_the_other(case):
    *_, engines, plan = case
    engines.codex = failed()
    detail = plan()
    review = detail["artifacts"]["plan_review"]
    assert [r["status"] for r in review["reviewers"]] == ["failed", "ok"]
    assert "quota exceeded" in review["reviewers"][0]["error"]
    assert list(results(detail)) == ["AGY-1"]


def test_all_reviewers_down_keeps_draft_and_says_unreviewed(case):
    *_, engines, plan = case
    engines.codex, engines.agy = failed(), failed("timeout")
    detail = plan()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert "初稿内容" in detail["artifacts"]["plan_md"]
    assert "未经复核" in detail["messages"][-1]["content"]


def _decide(result):
    return block("decisions", [{"id": i, "result": result, "reason": "r"} for i in ("Codex-1", "Codex-2", "AGY-1")])


@pytest.mark.parametrize("revise, reason", [
    (failed("budget"), "budget"),
    (CHAT.format("改好了") + FINAL, "没有按格式"),
    (_decide("adopted") + CHAT.format("改好了") + "# 方案\n只改这段", "不完整"),
    (_decide("adopted") + CHAT.format("改好了"), "不完整"),
    (_decide("adopted") + CHAT.format("改好了") + DRAFT, "没有变化"),
])
def test_bad_revision_keeps_draft_without_inventing_user_decisions(case, revise, reason):
    *_, engines, plan = case
    engines.revise = revise
    detail = plan()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert "初稿内容" in detail["artifacts"]["plan_md"]
    assert reason in detail["artifacts"]["plan_review"]["revise_error"]
    assert set(results(detail).values()) == {"unverified"}
    assert "裁决未完成" in detail["messages"][-1]["content"]


def test_rejecting_everything_never_touches_plan(case):
    *_, engines, plan = case
    engines.revise = _decide("rejected") + CHAT.format("都不成立") + FINAL
    detail = plan()
    assert "初稿内容" in detail["artifacts"]["plan_md"]
    assert not detail["artifacts"]["plan_review"]["revise_error"]


def test_unanswered_or_unknown_decision_is_unverified(case):
    *_, engines, plan = case
    engines.revise = block("decisions", [
        {"id": "Codex-1", "result": "adopted", "reason": "r"}, {"id": "Codex-2", "result": "maybe"},
    ]) + CHAT.format("说明") + FINAL
    assert results(plan()) == {"Codex-1": "adopted", "Codex-2": "unverified", "AGY-1": "unverified"}


def test_unformatted_review_is_not_lost(case):
    *_, engines, plan = case
    engines.codex = "Foo.java:12 没有加锁，两人同时保存会覆盖"
    plan()
    assert "两人同时保存会覆盖" in engines.calls[-1]["prompt"]


def test_engine_writing_plan_file_directly_is_undone(case):
    client, ctx, tid, engines, plan = case

    def write(cfg, kw):
        if kw["stage"] == plan_review.STAGE and cfg.engine == "agy":
            kw["workspace"].plan_path.write_text("# 被复核者覆盖")
    engines.hook = write
    engines.codex = engines.agy = block("findings", [])
    assert "初稿内容" in plan()["artifacts"]["plan_md"]


def test_stop_during_review_goes_to_gate_with_draft(case):
    client, ctx, tid, engines, _ = case

    def stop(cfg, kw):
        if kw["stage"] == plan_review.STAGE:
            ctx.runner.stop_task(tid)
    engines.hook = stop
    ctx.runner.start_to_plan_gate(tid)
    ctx.runner.wait_for_idle(tid)
    detail = client.get(f"/api/tasks/{tid}").json()
    assert ("claude", "revise") not in engines.stages()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert "中止" in detail["artifacts"]["plan_review"]["revise_error"]


def test_chat_is_not_auto_reviewed_and_manual_button_reviews_edited_plan(case):
    client, ctx, tid, engines, plan = case
    plan()
    before = len(engines.calls)
    ctx.runner.chat_plan(tid, message="改一下文案", sync=True)
    assert engines.stages()[-1] == ("claude", "analyze") and len(engines.calls) == before + 1

    edited = FINAL + "\n用户手工补充的一行"
    engines.revise = _decide("adopted") + CHAT.format("又改了一处") + edited + "\n再加一处校验"
    url = f"/api/tasks/{tid}"
    assert client.post(url + "/review-plan", json={"plan_content": edited}).status_code == 200
    ctx.runner.wait_for_idle(tid)
    detail = client.get(url).json()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert "再加一处校验" in detail["artifacts"]["plan_md"]
    prompts = [c["prompt"] for c in engines.calls[before + 1:]]
    assert all("用户手工补充的一行" in p for p in prompts)
    assert "没有新证据不要重复提" in prompts[0] and "Export.java:8" in prompts[0]
    assert detail["artifacts"]["requirement_sync"]["pending"]


def test_fresh_session_reanalysis_is_reviewed_again(case):
    client, ctx, tid, engines, plan = case
    plan()
    ctx.runner.chat_plan(tid, message="重新来", fresh_session=True, sync=True)
    assert engines.stages().count(("codex", "plan_review")) == 2


def test_missing_session_falls_back_to_new_one(case):
    *_, engines, plan = case
    engines.hook = lambda cfg, kw: (
        failed("No conversation found with session ID") if kw["stage"] == "analyze" and kw.get("resume_session_id") else None
    )
    detail = plan()
    assert "最终版，加锁后重新查询状态" in detail["artifacts"]["plan_md"]
    assert engines.calls[-1]["sid"] is None


def test_manual_review_guards_and_unexpected_error_returns_to_gate(case, monkeypatch):
    client, ctx, tid, engines, plan = case
    url = f"/api/tasks/{tid}/review-plan"
    assert client.post(url, json={}).status_code == 409
    plan()
    before = client.get(f"/api/tasks/{tid}").json()["artifacts"]["plan_md"]

    def boom(*a, **kw):
        raise RuntimeError("磁盘满")
    monkeypatch.setattr(plan_review, "run_plan_review", boom)
    ctx.runner.review_plan(tid, sync=True)
    detail = client.get(f"/api/tasks/{tid}").json()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL" and detail["artifacts"]["plan_md"] == before
    assert any(e["event_type"] == "PLAN_REVIEW_FAILED" for e in detail["events"])
    ctx.config.plan_review.reviewers = []
    assert client.post(url, json={}).status_code == 400


def test_pick_reviewers_excludes_author_and_mock_stays_mock():
    assert plan_review.pick_reviewers(AppConfig(), "claude") == []
    cfg = AppConfig(plan_review=PlanReviewConfig(
        reviewers=[StageEngineConfig(engine=e, model="m") for e in ("codex", "agy", "claude")]
    ))
    names = lambda author: [r.engine for r in plan_review.pick_reviewers(cfg, author)]
    assert names("claude") == ["codex", "agy"]
    assert names("codex") == ["agy", "claude"]
    assert names("agy") == ["codex", "claude"]
    assert names("mock") == ["mock", "mock"]


def test_first_plan_baseline_ignores_number_of_analyze_runs(case):
    client, ctx, tid, *_ = case
    for _ in range(2):
        run = ctx.db.create_step_run(task_id=tid, stage="analyze", engine="claude", model="")
        ctx.db.finish_step_run(run, status="SUCCESS", exit_code=0)
    requirement_sync.record_plan(ctx.db, tid, "", FINAL, "重新分析")
    assert not requirement_sync.status(ctx.db, tid, FINAL)["pending"]


def test_only_qualified_decisions_reach_user_and_invalid_links_stay_visible():
    items = [dict(id=str(i), title="意见") for i in range(8)]
    ask = dict(result="ask_user", kind="scope", reason="需求未包含历史订单，建议仅处理新增订单", question="是否补历史订单？")
    rows = [dict(ask, id="0"), dict(ask, id="1", question="是否补历史订单 ?"),
            dict(ask, id="2", kind="technical"), dict(ask, id="3", question=""),
            dict(id="4", result="duplicate", duplicate_of="5", reason="同一个问题"),
            dict(id="5", result="duplicate", duplicate_of="4", reason="同一个问题"),
            dict(id="6", result="duplicate", duplicate_of="unknown", reason="无效引用"),
            dict(ask, id="7"), dict(ask, id="7")]
    resolved = plan_review._decisions(items, rows)
    assert [i["result"] for i in resolved] == ["ask_user", "duplicate"] + ["unverified"] * 6
    assert resolved[1]["duplicate_of"] == "0"


def test_markdown_revision_updates_requirement_and_guards_cases(case):
    _, ctx, tid, engines, plan = case
    requirement = "# 新解读\n保存后再次确认。\n```mermaid\nflowchart TD\nA --> B\n```"
    engines.revise = _decide("adopted").replace('{"decisions":', '{"revision":' + json.dumps(
        {"requirement": requirement}) + ', "decisions":') + CHAT.format("更新解读") + FINAL
    detail = plan()
    ws = ctx.runner._load_workspace(ctx.db.get_task(tid))
    assert ws.read_text(ws.requirement_path).strip() == requirement
    assert detail["artifacts"]["plan_review"]["requirement_updated"]
    for bad in [FINAL.replace("1.1", "2.1"), FINAL.replace("trade_cloud", "other")]:
        with pytest.raises(ValueError):
            plan_review._apply_markdown(ws, DRAFT, bad, {}, ["trade_cloud", "other"])
    assert "加锁后重新查询状态" in ws.read_text(ws.plan_path)


def test_review_card_distinguishes_legacy_risks_and_decisions():
    import shutil
    import subprocess

    if not shutil.which("node"):
        pytest.skip("需要 Node 验证控制台复核卡片")
    script = r"""
const fs = require('node:fs'), vm = require('node:vm'), assert = require('node:assert/strict');
const task = {id: 16, extra_context: {openspec: {version: 'v1'}}, status: 'WAIT_PLAN_APPROVAL'};
const review = {spec_version: 'v1', reviewers: [{label:'AGY', status:'ok', count:10}],
  items: Array.from({length:10}, (_, i) => ({id:'AGY-'+i, title:'原始意见'+i, result:'ask_user'}))};
const detail = {task, plan_reviewers:['AGY'], artifacts:{plan_review:review}};
let draft = '已有回复';
const ctx = {state:{selectedDetail:detail}, isSectionOpen:(_,key,open)=>open,
  getComposerDraft:()=>draft, setComposerDraft:(_,value)=>{ draft=value; },
  document:{getElementById:()=>null}, renderDetail:()=>{}, toast:()=>{},
  esc:s=>String(s).replaceAll('<','&lt;')};
vm.runInNewContext(fs.readFileSync('web/static/plan-review.js','utf8'),ctx);
const render = ()=>ctx.renderPlanReview(task,detail), hint = ()=>ctx.planReviewGateHint(detail);
assert(render().includes('旧版意见未分类') && !render().includes('待你判断 10') && !hint().includes('10'));
review.items = [{...review.items[0], result:'adopted'}];
review.summary = '等待退出\n<script>';
assert(render().includes('待你判断 0 项') && render().includes('&lt;script>') && !render().includes('原始意见0'));
review.items[0].result = 'unverified';
assert(hint().includes('技术风险') && !hint().includes('待你判断'));
Object.assign(review.items[0], {result:'ask_user',question:'是否处理历史数据？'});
assert(render().includes('回复这个问题') && hint().includes('1 项待你判断'));
assert(render().indexOf('是否处理历史数据') < render().indexOf('原始意见0'));
ctx.answerPlanReview('AGY-0');
draft += '只处理新数据';
ctx.answerPlanReview('AGY-0');
assert(draft.startsWith('已有回复') && draft.endsWith('只处理新数据') && draft.split('我的决定').length===2);
review.revise_error = '超时';
assert(render().includes('裁决未完成') && hint().includes('原稿'));
review.spec_version = 'old';
assert(!render().includes('回复这个问题') && !render().includes('&lt;script>') && hint().includes('又改过'));
"""
    subprocess.run(["node", "-e", script], check=True, timeout=10)
