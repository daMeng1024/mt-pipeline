"""单仓 OpenSpec 流水线，临时 Git 仓和 mock 引擎，不调用 AI 或外部业务环境。"""
import shutil

import pytest
from fastapi.testclient import TestClient

from mt_pipeline import openspec_flow as flow
from mt_pipeline.app import create_app
from tests.test_pipeline_enhancements import _init_git_repo, _make_test_config


@pytest.fixture
def pipeline(tmp_path):
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cfg = _make_test_config(tmp_path, repo)
    app = create_app(cfg)
    ctx = app.state.ctx
    ctx.runner.model_catalog = None
    client = TestClient(app)
    return client, ctx


def create(client, **kwargs):
    response = client.post("/api/tasks", json={
        "zentao_ref": "task-19094", "manual_title": "迁移", "project": "trade_cloud",
        "skip_zentao_fetch": True, "auto_start": False, **kwargs,
    })
    assert response.status_code == 200, response.text
    return response.json()["task"]["id"]


def start(client, ctx):
    tid = create(client, planning_mode="openspec")
    ctx.runner.start_to_plan_gate(tid, sync=True)
    task = ctx.db.get_task(tid)
    assert task["status"] == "WAIT_PLAN_APPROVAL", task["error_message"]
    return tid, task, ctx.runner._load_workspace(task)


@pytest.mark.skipif(not shutil.which("openspec"), reason="需要本机 OpenSpec CLI")
def test_real_cli_with_mock_engine(pipeline):
    client, ctx = pipeline
    tid, task, ws = start(client, ctx)
    assert ws.dir.name == f"mt-{tid}"
    assert flow.read(task, ws).scenarios[0].id == "1.1"
    assert (ws.dir / flow.current(task)["path"] / "tasks.md").exists()


@pytest.fixture
def simulated(pipeline, monkeypatch):
    from mt_pipeline import openspec_offline, rework

    def convert(change, mapping, *, generated):
        spec = (change / "specs/business/spec.md").read_text()
        plan = openspec_offline.render(spec, mapping, generated=generated)
        tasks = [dict(description=line[6:], done=False) for line in (change / "tasks.md").read_text().splitlines()
                 if line.startswith("- [ ] ")]
        return dict(plan=plan, cases=rework.plan_cases(plan), cli="test", tasks=tasks)

    monkeypatch.setattr(flow, "convert", convert)
    monkeypatch.setattr(flow, "cli_version", lambda _: "test")
    client, ctx = pipeline
    tid, task, ws = start(client, ctx)
    return client, ctx, tid, task, ws


def test_question_revise_approve_and_implement(simulated):
    client, ctx, tid, task, ws = simulated
    route = f"/api/tasks/{tid}"
    first = flow.current(task)
    version = first["version"]
    assert [r["stage"] for r in ctx.db.list_step_runs(tid)] == ["analyze", "intake"]
    author = task["session_map"]["analyze"]
    for action in ("ask", "revise"):
        response = client.post(route + "/chat-plan", json=dict(spec_version=version, message="验收依据", action=action))
        assert response.status_code == 200, response.text
        ctx.runner.wait_for_idle(tid)
        task = ctx.db.get_task(tid)
        assert not task["error_message"], task["error_message"]
        if action == "ask":
            assert flow.current(task) == first
            assert task["extra_context"]["spec_qa_session"] != author == task["session_map"]["analyze"]
    second = flow.current(task)
    assert second["number"] == 2 and "spec_qa_session" not in task["extra_context"]
    assert (ws.dir / first["path"]).exists()
    assert client.post(route + "/approve-plan", json=dict(spec_version=version)).status_code == 409
    assert client.post(route + "/review-plan", json=dict(spec_version=version)).status_code == 409
    assert client.post(route + "/chat-plan", json=dict(message="继续", spec_version=version)).status_code == 409
    assert client.post(route + "/approve-plan", json=dict(spec_version=second["version"])).status_code == 200
    ctx.runner.wait_for_idle(tid)
    task = ctx.db.get_task(tid)
    assert task["status"] != "FAILED", task["error_message"]
    stages = [r["stage"] for r in ctx.db.list_step_runs(tid)]
    assert stages.count("analyze") == 2 and "clarify" not in stages and "implement" in stages
    assert task["extra_context"]["validation_cases"][0]["title"] == "操作成功"
    assert client.post(route + "/approve-plan", json=dict(spec_version=second["version"])).status_code == 409
    flow.approved(task, ws)


@pytest.mark.parametrize("partial", ["查到 1 笔缺码", ""])
def test_unfinished_question_keeps_findings(simulated, monkeypatch, partial):
    from mt_pipeline.engines import EngineResult

    _, ctx, tid, task, _ = simulated
    prompts = []

    def timeout(**kwargs):
        prompts.append(kwargs["prompt"])
        run_id = ctx.db.create_step_run(task_id=tid, stage=kwargs["stage"], engine="mock")
        return run_id, EngineResult(exit_code=124, output_text="", command_display="", log_path="",
                                    session_id="qa-1", error_summary="引擎执行超时", partial_text=partial)

    monkeypatch.setattr(ctx.runner, "_execute_ai_step", timeout)
    ctx.runner.chat_plan(tid, message="缺多少", sync=True, question=True)
    latest = ctx.db.get_task(tid)
    # 仍算失败、规格不变，但查到的内容和会话都留下
    assert latest["status"] == "WAIT_PLAN_APPROVAL" and "超时" in latest["error_message"]
    assert flow.current(latest) == flow.current(task)
    assert ctx.db.list_step_runs(tid)[0]["status"] == "FAILED"
    assert "不要等待或轮询" in prompts[0]
    last = ctx.db.list_messages(tid)[-1]
    if partial:
        assert last["role"] == "assistant" and partial in last["content"] and "没答完" in last["content"]
        assert latest["extra_context"]["spec_qa_session"] == "qa-1"
    else:
        assert last["role"] == "user" and "spec_qa_session" not in latest["extra_context"]


def test_no_bypass_and_new_instance(simulated):
    client, ctx, tid, task, ws = simulated
    url = f"/api/tasks/{tid}/approve-plan"
    version = flow.current(task)["version"]
    for payload in ({}, {"spec_version": version, "plan_content": "改过的方案"},
                    {"spec_version": version, "extra_instructions": "多改一处"},
                    {"spec_version": version, "target_projects": ["trade-web"]}):
        assert client.post(url, json=payload).status_code == 409
    with pytest.raises(ValueError, match="批准"):
        ctx.runner._stage_implement(tid)
    assert not ctx.db.list_task_locked_slots(tid)
    other, _, ws2 = start(client, ctx)
    assert ws2.dir != ws.dir and ws2.dir.parent == ws.dir.parent
    legacy = ctx.db.get_task(create(client))
    assert not flow.enabled(legacy)
    assert ctx.runner._load_workspace(legacy).dir == ws.dir.parent.parent
    ws.plan_path.write_text("手改阅读稿")
    assert client.post(url, json={"spec_version": version}).status_code == 409
    assert not ctx.db.get_task(tid)["extra_context"].get("approved_spec")


def test_failed_revision_preserves_previous(simulated, monkeypatch):
    _, ctx, tid, task, ws = simulated

    def fail(*args, **kwargs):
        raise FileNotFoundError("openspec")

    monkeypatch.setattr(flow, "convert", fail)
    ctx.runner.chat_plan(tid, message="加一个边界", sync=True)
    latest = ctx.db.get_task(tid)
    assert latest["status"] == "WAIT_PLAN_APPROVAL"
    assert "校验失败" in latest["error_message"]
    assert flow.current(latest) == flow.current(task)
    assert len(list((ws.dir / "versions").iterdir())) == 1
    flow.read(latest, ws)


def test_case_change_creates_version_and_retest(simulated):
    from mt_pipeline import case_revision, rework
    _, ctx, tid, task, ws = simulated
    old = flow.current(task)
    ctx.db.mutate_extra_context(tid, lambda ex: ex.update(
        approved_spec=old["version"], validation_cases=rework.plan_cases(ws.plan_path.read_text())))
    change = case_revision.CaseChange(id="1.1", before="操作成功", title="只生成一条记录", reason="明确预期")
    case_revision.apply_changes(ctx.runner, ctx.db.get_task(tid), [change], "人工")
    latest = ctx.db.get_task(tid)
    flow.approved(latest, ws)
    assert flow.current(latest)["number"] == 2
    assert flow.read(latest, ws).scenarios[0].then == change.title
    assert latest["extra_context"]["revision_required"] == ["1.1"]
    assert "操作成功" in (ws.dir / old["path"] / "specs/business/spec.md").read_text()
    assert "只生成一条记录" in ws.requirement_path.read_text()


def test_default_and_inbox_engines(pipeline):
    client, ctx = pipeline
    ctx.config.engines["analyze"].engine = "claude"
    ctx.config.engines["implement"].engine = "claude"
    old = ctx.db.get_task(create(client))
    assert ctx.runner.resolve_stage_engine(old, "analyze").engine == "claude"
    response = client.post("/api/zentao/inbox/enqueue", json={
        "items": [{"zentao_id": "19095", "planning_mode": "openspec"}], "auto_start": False})
    assert response.status_code == 200
    task = ctx.db.get_task(response.json()["created"][0]["id"])
    assert flow.enabled(task)
    assert ctx.runner.resolve_stage_engine(task, "analyze").engine == "codex"
    assert ctx.runner.resolve_stage_engine(task, "implement").engine == "claude"
    for mode, code in (("other", 422), ("openspec", 400)):
        response = client.post("/api/tasks", json={
            "zentao_ref": "19096", "auto_start": False, "planning_mode": mode,
            "engine_overrides": {"analyze": {"engine": "claude"}}})
        assert response.status_code == code


def test_pending_product_reply_and_double_approval(simulated, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    client, ctx, tid, task, ws = simulated
    calls = []
    monkeypatch.setattr(ctx.runner, "approve_plan_and_continue", lambda *a, **k: calls.append(a))
    route = f"/api/tasks/{tid}/approve-plan"
    payload = {"spec_version": flow.current(task)["version"], "preferred_slots": {"trade_cloud": "slot1"}}
    inquiry = ctx.db.create_inquiry(task_id=tid)
    ctx.db.update_inquiry(inquiry["id"], pending_replies=[{"content": "需确认"}])
    assert client.post(route, json=payload).status_code == 409
    ctx.db.update_inquiry(inquiry["id"], pending_replies=[])
    with ThreadPoolExecutor(max_workers=2) as pool:
        codes = list(pool.map(lambda _: client.post(route, json=payload).status_code, range(2)))
    assert sorted(codes) == [200, 409]
    assert len(calls) == 1
    flow.approved(ctx.db.get_task(tid), ws)


def test_changed_input_or_original_blocks_approval(simulated):
    client, _, tid, task, ws = simulated
    url = f"/api/tasks/{tid}/approve-plan"
    payload = {"spec_version": flow.current(task)["version"]}
    for path in (ws.zentao_md_path, ws.dir / flow.current(task)["path"] / "tasks.md"):
        original = path.read_text()
        path.write_text(original + "意外修改")
        assert client.post(url, json=payload).status_code == 409
        path.write_text(original)
    flow.read(task, ws)


def test_review_is_advisory(simulated, monkeypatch):
    from mt_pipeline import plan_review
    from mt_pipeline.config import StageEngineConfig

    client, ctx, tid, task, ws = simulated
    ctx.config.plan_review.reviewers = [StageEngineConfig(engine="mock")]
    monkeypatch.setattr(plan_review, "_to_items", lambda label, _: [
        dict(id="mock-1", title="漏项", reviewer=label, level="P1", evidence="依据",
             scenario="异常", suggestion="补充", result="", reason="")])
    version = flow.current(task)["version"]
    assert client.post(f"/api/tasks/{tid}/review-plan", json={"spec_version": version}).status_code == 200
    ctx.runner.wait_for_idle(tid)
    review = plan_review.load_review(ws)
    assert review["spec_version"] == version and review["items"][0]["result"] == "unverified"
    assert review["revise_error"]
    assert [r["stage"] for r in ctx.db.list_step_runs(tid)].count("analyze") == 2
    flow.read(ctx.db.get_task(tid), ws)


def test_reject_unlinked_step_and_dropped_case(simulated):
    _, _, _, task, ws = simulated
    draft = flow.read(task, ws)
    draft.tasks = ["无编号"]
    with pytest.raises(ValueError, match="关联"):
        flow.prepare(task, ws, draft, flow.current(task)["baseline"])
    draft.scenarios[0].id = "2.1"
    with pytest.raises(ValueError, match="遗漏"):
        flow.prepare(task, ws, draft, flow.current(task)["baseline"])


def test_missing_cli_stops_before_ai(pipeline, monkeypatch):
    client, ctx = pipeline
    tid = create(client, planning_mode="openspec")

    def missing(_):
        raise FileNotFoundError("openspec")

    monkeypatch.setattr(flow, "cli_version", missing)
    ctx.runner.start_to_plan_gate(tid, sync=True)
    task = ctx.db.get_task(tid)
    assert task["status"] == "FAILED" and "CLI 不可用" in task["error_message"]
    assert [r["stage"] for r in ctx.db.list_step_runs(tid)] == ["intake"]


def _review_engines(ctx, monkeypatch, revision, *, findings=True, adopt=True):
    import json
    from mt_pipeline import runner
    from mt_pipeline.config import StageEngineConfig
    from mt_pipeline.engines import EngineResult

    ctx.config.plan_review.reviewers = [StageEngineConfig(engine="mock") for _ in range(2)]
    original = runner.run_engine
    calls = []

    def engine(cfg, **kw):
        if kw["stage"] == "plan_review":
            calls.append("review")
            data = {"findings": [{"title": "等待退出", "evidence": "Foo.java:12"}] if findings else []}
        elif kw["stage"] == "analyze" and "## 复核意见" in kw["prompt"]:
            calls.append("revise")
            assert cfg.readonly and not cfg.extra_args
            assert "Mock2-1" in kw["prompt"] and "scenarios" in kw["prompt"]
            data = {"decisions": [
                dict(id="Mock-1", result="adopted" if adopt else "rejected", reason="Foo.java:12 已核实"),
                dict(id="Mock2-1", result="duplicate", reason="同一根因", duplicate_of="Mock-1"),
            ], "revision": revision}
        else:
            return original(cfg, **kw)
        text = "```plan-review-json\n" + json.dumps(data, ensure_ascii=False) + "\n```\n"
        if kw["stage"] == "analyze":
            text += "<!-- CHAT_REPLY_START -->\n等待旧进程退出并校验。\n<!-- CHAT_REPLY_END -->"
        return EngineResult(0, text, "mock", "", session_id="author")

    monkeypatch.setattr(runner, "run_engine", engine)
    return calls


@pytest.mark.skipif(not shutil.which("openspec"), reason="需要本机 OpenSpec CLI")
def test_auto_review_publishes_one_validated_version_and_rejects_stale_approval(pipeline, monkeypatch):
    from mt_pipeline import plan_review, requirement_sync

    client, ctx = pipeline
    initial = flow.parse(flow.mock("trade_cloud"))
    revision = dict(design=initial.design + "\n等待退出并检查结果。", requirement=initial.requirement.replace("查看", "确认"),
                    scenarios=[initial.scenarios[0].model_dump(),
                               dict(id="1.2", key=False, name="超时", when="等待超时", then="停止启动并提示")],
                    tasks=["处理退出和超时，验证 1.1 和 1.2"])
    calls = _review_engines(ctx, monkeypatch, revision)
    tid, task, ws = start(client, ctx)
    review = plan_review.load_review(ws)
    assert calls == ["review", "review", "revise"]
    assert not review["revise_error"], review
    assert flow.current(task)["number"] == 2
    assert review["spec_version"] == flow.current(task)["version"]
    assert plan_review.counts(review)["duplicate"] == 1 and not plan_review.counts(review)["ask_user"]
    assert review["summary"] == "等待旧进程退出并校验。"
    assert flow.read(task, ws).tasks == revision["tasks"]
    assert "等待退出" in ws.read_text(ws.plan_path) and "1.2" in ws.read_text(ws.plan_path)
    assert ws.read_text(ws.requirement_path).strip() == revision["requirement"]
    sync = requirement_sync.status(ctx.db, tid, ws.read_text(ws.plan_path))
    assert review["plan_hash"] == sync["synced"] and not sync["pending"]
    first = next((ws.dir / "versions").glob("v1-*"))
    assert "等待退出" not in (first / "plan.md").read_text()
    assert client.post(f"/api/tasks/{tid}/approve-plan", json={"spec_version": first.name}).status_code == 409


@pytest.mark.parametrize("revision,findings,adopt,failed", [
    ({}, False, False, False), ({"design": "不应发布"}, True, False, False),
    ({}, True, True, True), ({"project": "other"}, True, True, True),
    ({"tasks": ["缺少关联编号"]}, True, True, True),
    ({"scenarios": [dict(id="1.2", key=True, name="新", when="条件", then="预期")]}, True, True, True),
])
def test_manual_review_no_change_or_failure_keeps_spec(simulated, monkeypatch, revision, findings, adopt, failed):
    from mt_pipeline import plan_review

    client, ctx, tid, task, ws = simulated
    calls = _review_engines(ctx, monkeypatch, revision, findings=findings, adopt=adopt)
    ctx.runner.review_plan(tid, sync=True)
    current = ctx.db.get_task(tid)
    assert current["status"] == "WAIT_PLAN_APPROVAL" and flow.current(current) == flow.current(task)
    flow.read(current, ws)
    review = plan_review.load_review(ws)
    assert calls.count("revise") == int(findings)
    assert bool(review["revise_error"]) == failed
    assert not plan_review.counts(review)["ask_user"]
    assert len(list((ws.dir / "versions").iterdir())) == 1
    if failed:
        assert plan_review.counts(review)["unverified"] == 2
        assert any(step["status"] == "FAILED" for step in ctx.db.list_step_runs(tid))


def test_manual_review_syncs_new_version_without_second_review(simulated, monkeypatch):
    from mt_pipeline import plan_review, requirement_sync

    client, ctx, tid, task, ws = simulated
    calls = _review_engines(ctx, monkeypatch, {"design": flow.read(task, ws).design + "\n补充退出校验。"})
    ctx.runner.review_plan(tid, sync=True)
    updated = ctx.db.get_task(tid)
    review = plan_review.load_review(ws)
    assert not review["revise_error"], review
    assert calls == ["review", "review", "revise"]
    assert flow.current(updated)["number"] == 2 and review["spec_version"] == flow.current(updated)["version"]
    assert not requirement_sync.status(ctx.db, tid, ws.read_text(ws.plan_path))["pending"]
