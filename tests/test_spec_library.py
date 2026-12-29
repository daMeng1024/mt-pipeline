"""用隔离的任务库验证长期规格。仅真实 CLI 用例需要本机 openspec。"""
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from mt_pipeline import case_revision, openspec_flow as flow, rework, spec_library as lib
from mt_pipeline.release_followup import ReleaseFollowups
from tests.test_openspec_flow import create, pipeline, simulated, start


def seed(root, module="order-submission"):
    path = root / "specs" / module / "spec.md"
    path.parent.mkdir(parents=True)
    path.write_text("""# 订单提交 Specification

## Purpose
提交约束。来源 #17111。

## Requirements

### Requirement: 导入错误汇总
系统 SHALL 汇总错误。

#### Scenario: 汇总
- **WHEN** 导入出错
- **THEN** 汇总旧结果

### Requirement: 保留运费
系统 SHALL 保留运费。

#### Scenario: 运费
- **WHEN** 结算
- **THEN** 保留原运费
""")
    return path


def deliver(ctx, task, ws):
    v = flow.current(task)["version"]
    mr = dict(already_merged=True, project_path="mock/trade_cloud", mr_iid=1, web_url="https://example.invalid/1")
    rel = dict(ok=True, dry_run=False, phase="merged", mrs=[mr],
               sql_count=0, pending_sql_count=0, spec_version=v, followup=dict(merged=True))
    extra = dict(task["extra_context"], approved_spec=v, delivered_spec=v,
                 validation_cases=rework.plan_cases(ws.plan_path.read_text()), master_release=rel)
    ctx.db.update_task(task["id"], status="DELIVERED", extra_context=extra)
    return ctx.db.get_task(task["id"])


def test_search_scope_and_legacy_task(simulated):
    client, ctx, tid, task, ws = simulated
    root = lib.project_dir(ws.root, task["project"])
    for other in ("archive", "pending", "experiments"):
        seed(root / other)
    seed(lib.project_dir(ws.root, "trade-web"))
    route = f"/api/tasks/{tid}/spec-library"
    assert client.get(route, params=dict(q="导入错误")).json()["items"] == []
    seed(root)
    hits = client.get(route, params=dict(q="导入错误")).json()["items"]
    assert len(hits) == 1 and hits[0]["source"] == "#17111"
    assert hits[0]["ref"] in lib.context(hits)
    assert client.get(route).json()["items"] == []
    assert client.get(f"/api/tasks/{create(client)}/spec-library").status_code == 404
    with pytest.raises(ValueError):
        lib.project_dir(ws.root, "../trade-web")
    (root / "specs/link").symlink_to(root / "specs/order-submission")
    with pytest.raises(ValueError):
        lib.search(ws.root, "trade_cloud", "导入错误")


def test_revise_with_explicit_reference(simulated, monkeypatch):
    client, ctx, tid, task, ws = simulated
    file = seed(lib.project_dir(ws.root, task["project"]))
    original = file.read_text()
    hits = lib.search(ws.root, task["project"], "导入错误")
    draft = flow.read(task, ws)
    draft.scenarios[0].replaces = "unknown"
    with pytest.raises(ValueError, match="只能替换"):
        lib.change_plan(ws, task, draft, hits)
    draft.scenarios[0].replaces = hits[0]["ref"]
    meta, docs = flow.prepare(task, ws, draft, flow.current(task)["baseline"], refs=hits)
    flow.publish(ctx.db, task, ws, meta, docs)
    assert "替换「导入错误汇总」" in ws.plan_path.read_text()
    route = f"/api/tasks/{tid}/spec-library"
    assert client.get(route).json()["items"] == hits
    task = deliver(ctx, ctx.db.get_task(tid), ws)
    monkeypatch.setattr(lib, "validate", lambda *a: None)
    result = lib.archive(ctx.db, ws.root, tid, meta["version"])
    target = Path(result["path"])
    assert (target / "before.md").read_text() == original
    assert (target / "after.md").read_text() == file.read_text()
    assert "保留原运费" in file.read_text() and "汇总旧结果" not in file.read_text()
    assert "操作成功" in file.read_text()
    assert lib.archive(ctx.db, ws.root, tid, meta["version"]) == result
    assert client.get(route).json()["items"] == hits
    assert client.get(route, params=dict(q="导入错误")).json()["items"] == []


def test_stale_approval_and_archive(simulated):
    client, ctx, tid, task, ws = simulated
    file = seed(lib.project_dir(ws.root, task["project"]))
    version = flow.current(task)["version"]
    response = client.post(f"/api/tasks/{tid}/approve-plan", json=dict(spec_version=version))
    assert response.status_code == 409
    deliver(ctx, task, ws)
    lib.after_release(ctx.db, ws.root, tid)
    assert ctx.db.get_task(tid)["extra_context"]["spec_archive"]["status"] == "failed"
    assert "操作成功" not in file.read_text() and not (file.parents[2] / "archive").exists()


def test_cannot_drop_scenario_or_silently_override(simulated):
    _, ctx, tid, task, ws = simulated
    file = seed(lib.project_dir(ws.root, task["project"]))
    draft = flow.read(task, ws)
    draft.scenarios[0].name = "汇总"
    draft.scenarios[0].when = "导入出错"
    with pytest.raises(ValueError, match="冲突"):
        lib.change_plan(ws, task, draft, [])
    file.write_text(file.read_text().replace("### Requirement: 保留运费", ""))
    refs = lib.search(ws.root, task["project"], "导入错误")
    draft.scenarios[0].replaces = refs[0]["ref"]
    draft.scenarios.append(draft.scenarios[0].model_copy(update=dict(id="1.2", name="无关场景")))
    with pytest.raises(ValueError, match="不能遗漏"):
        lib.change_plan(ws, task, draft, refs)


def test_release_guards(simulated):
    client, ctx, tid, task, ws = simulated
    assert not lib.ready(task)
    task = deliver(ctx, task, ws)
    assert lib.ready(task)
    ex = task["extra_context"]
    rel = ex["master_release"]
    for k, value in dict(phase="promoted", ok=False, dry_run=True, pending_sql_count=1, spec_version="old",
                         followup={}, mrs=[dict(already_merged=False)]).items():
        assert not lib.ready(dict(task, extra_context=dict(ex, master_release=dict(rel, **{k: value}))))
    for k, value in dict(approved_spec="old", delivered_spec="old", selftest_gate=dict(failed_ids=["1.1"]),
                         pending_case_changes=[1], revision_required=True, planning_mode="legacy").items():
        assert not lib.ready(dict(task, extra_context=dict(ex, **{k: value})))
    assert not lib.ready(dict(task, status="WAIT_MR_APPROVAL"))
    assert client.post(f"/api/tasks/{tid}/spec-library/archive?spec_version=old").status_code == 409


def test_interrupted_archive_retry(simulated, monkeypatch):
    client, ctx, tid, task, ws = simulated
    task = deliver(ctx, task, ws)
    version = flow.current(task)["version"]
    root = lib.project_dir(ws.root, task["project"])
    file = root / "specs/order-submission/spec.md"
    monkeypatch.setattr(lib, "validate", lambda *a: None)
    with monkeypatch.context() as patch:
        def fail(*args):
            raise OSError("disk full")
        patch.setattr(case_revision, "_replace", fail)
        lib.after_release(ctx.db, ws.root, tid)
    assert not file.exists()
    assert ctx.db.get_task(tid)["extra_context"]["spec_archive"]["status"] == "failed"
    route = f"/api/tasks/{tid}/spec-library/archive?spec_version={version}"
    after = root / "archive" / f"mt-{tid}-{version}" / "after.md"
    expected = after.read_text()
    after.write_text("改写快照")
    assert client.post(route).status_code == 409 and not file.exists()
    after.write_text(expected)
    response = client.post(route)
    assert response.status_code == 200, response.text
    assert file.read_text() == expected and file.read_text().count("### Requirement:") == 1
    assert client.post(route).json() == response.json()


@pytest.mark.skipif(not shutil.which("openspec"), reason="需要本机 OpenSpec CLI")
def test_followup_real_cli_then_next_task(pipeline, monkeypatch):
    from mt_pipeline.master_release import MasterReleaseReport, PromotedMrRecord, build_sql_release_plan

    client, ctx = pipeline
    tid, task, ws = start(client, ctx)
    task = deliver(ctx, task, ws)
    ctx.db.mutate_extra_context(tid, lambda ex: ex.pop("master_release"))
    mr = PromotedMrRecord("mock/trade_cloud", 1, "https://example.invalid/1", "feature/mock",
                          "Draft", "测试", True, "mock")
    report = MasterReleaseReport("19094", "task", "迁移", True, "Web", build_sql_release_plan(), mrs=[mr])
    ctx.master_release._sync_local_task_release_stage(report, dry_run=True)
    assert "spec_version" not in ctx.db.get_task(tid)["extra_context"]["master_release"]
    report.dry_run = False
    ctx.master_release._sync_local_task_release_stage(report, dry_run=False)
    task = ctx.db.get_task(tid)
    rel = task["extra_context"]["master_release"]
    assert rel["spec_version"] == flow.current(task)["version"] and not lib.ready(task)
    follow = ReleaseFollowups(SimpleNamespace(db=ctx.db, config=ctx.config, event_bus=None))
    monkeypatch.setattr(follow, "_save", lambda s: None)
    state = follow._new(task, rel)
    state["mrs"][0]["already_merged"] = True
    state.update(merged=True, pending=1)
    follow._publish(state, task, "refresh")
    assert not ctx.db.get_task(tid)["extra_context"].get("spec_archive")
    state["pending"] = 0
    follow._publish(state, task, "refresh")
    outcome = ctx.db.get_task(tid)["extra_context"]["spec_archive"]
    assert outcome["status"] == "done", outcome
    record = json.loads((Path(outcome["path"]) / "record.json").read_text())
    assert record["pipeline_id"] == tid
    new = create(client, zentao_ref="task-19095", manual_title="用户提交", planning_mode="openspec")
    ctx.runner.start_to_plan_gate(new, sync=True)
    refs = client.get(f"/api/tasks/{new}/spec-library").json()["items"]
    assert refs and f"mt-{tid}" in refs[0]["source"]
