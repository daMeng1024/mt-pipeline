"""编码后原生「提意见改代码」全链路专项测试（0 真实 AI / GitLab / 钉钉）。"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    DingTalkControlConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.db import Database
from mt_pipeline.dingtalk_bot import DingTalkControlPoller
from mt_pipeline.models import TaskStatus
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.repo_pool import RepoPoolError, RepoPoolManager, inspect_repo
from mt_pipeline.workspace import TaskWorkspace


def _git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(cwd), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip()


def _init_bare_and_slots(tmp_path: Path) -> tuple[Path, Path, Path]:
    bare = tmp_path / "origin.git"
    bare.mkdir(parents=True)
    subprocess.run(["git", "init", "--bare", "-b", "master", str(bare)], check=True, capture_output=True)

    slot1 = tmp_path / "slot1"
    subprocess.run(["git", "clone", str(bare), str(slot1)], check=True, capture_output=True)
    _git(slot1, "config", "user.email", "dev@test.local")
    _git(slot1, "config", "user.name", "Dev")
    (slot1 / "README.md").write_text("# init\n", encoding="utf-8")
    _git(slot1, "add", "README.md")
    _git(slot1, "commit", "-m", "init")
    _git(slot1, "push", "-u", "origin", "master")

    slot2 = tmp_path / "slot2"
    subprocess.run(["git", "clone", str(bare), str(slot2)], check=True, capture_output=True)
    _git(slot2, "config", "user.email", "dev@test.local")
    _git(slot2, "config", "user.name", "Dev")
    return bare, slot1, slot2


def _make_app_cfg(tmp_path: Path, slot1: Path, slot2: Path) -> AppConfig:
    mock_engines = {
        k: StageEngineConfig(engine="mock", readonly=(k in ("clarify", "analyze", "review", "draft_mr")))
        for k in ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
    }
    return AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "no-tpl"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        dingtalk_control=DingTalkControlConfig(enabled=False),
        engines=mock_engines,
        repo_pool=[
            RepoPoolEntry(name="slot1", project="trade_cloud", path=str(slot1), base_branch="master"),
            RepoPoolEntry(name="slot2", project="trade_cloud", path=str(slot2), base_branch="master"),
        ],
    )


def test_checkout_existing_branch_remote_track_ff_dirty_and_missing(tmp_path: Path) -> None:
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    cfg = _make_app_cfg(tmp_path, slot1, slot2)
    db = Database(cfg.paths.db_path)
    mgr = RepoPoolManager(cfg, db)
    br = "feature/mengtian/task-18980-prime"

    # slot1 建特性分支并推送 v1 到 origin
    _git(slot1, "checkout", "-b", br)
    (slot1 / "feature.txt").write_text("v1\n", encoding="utf-8")
    _git(slot1, "add", "feature.txt")
    _git(slot1, "commit", "-m", "feat v1")
    _git(slot1, "push", "-u", "origin", br)

    # 1. 全新干净槽位 slot2 本地没有该分支 → 自动 fetch + tracking checkout
    res1 = mgr.checkout_existing_branch(repo_path=slot2, target_branch=br, fetch_remote=True)
    assert res1["action"] == "checked_out_remote_tracking"
    assert (slot2 / "feature.txt").read_text(encoding="utf-8") == "v1\n"

    # 2. slot1 再推 v2，slot2 切回 master 后再 checkout → 本地落后自动 fast-forward
    (slot1 / "feature.txt").write_text("v2\n", encoding="utf-8")
    _git(slot1, "add", "feature.txt")
    _git(slot1, "commit", "-m", "feat v2")
    _git(slot1, "push", "origin", br)

    _git(slot2, "checkout", "master")
    res2 = mgr.checkout_existing_branch(repo_path=slot2, target_branch=br, fetch_remote=True)
    assert res2["action"] == "checked_out_local_fast_forwarded"
    assert (slot2 / "feature.txt").read_text(encoding="utf-8") == "v2\n"

    # 3. 脏工作区拒绝切分支
    _git(slot2, "checkout", "master")
    (slot2 / "dirty.txt").write_text("keep\n", encoding="utf-8")
    with pytest.raises(RepoPoolError, match="未提交改动"):
        mgr.checkout_existing_branch(repo_path=slot2, target_branch=br, fetch_remote=True)
    (slot2 / "dirty.txt").unlink()

    # 4. 不存在的分支报错
    with pytest.raises(RepoPoolError, match="均未找到原特性分支"):
        mgr.checkout_existing_branch(
            repo_path=slot2, target_branch="feature/not-exists-999", fetch_remote=True
        )


def test_code_feedback_api_guards_and_delivered_slot_rebind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    cfg = _make_app_cfg(tmp_path, slot1, slot2)
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    br = "feature/mengtian/task-18980-prime"
    _git(slot1, "checkout", "-b", br)
    (slot1 / "Demo.java").write_text("class Demo { int a = 1; }\n", encoding="utf-8")
    _git(slot1, "add", "Demo.java")
    _git(slot1, "commit", "-m", "feat: demo")
    _git(slot1, "push", "-u", "origin", br)
    _git(slot1, "checkout", "master")

    task = ctx.db.create_task(
        zentao_id="18980",
        item_type="task",
        zentao_url="https://zentao.example.com/zentao/task-view-18980.html",
        title="FBA 货件 Prime 日期",
        project="trade_cloud",
        selftest_mode="auto_local",
    )
    tid = task["id"]
    ws = TaskWorkspace(cfg.paths.agent_workspace_root, tmp_path / "ws" / "tasks" / "18980-fba")
    ws.docs_dir.mkdir(parents=True, exist_ok=True)
    ws.evidence_dir.mkdir(parents=True, exist_ok=True)
    ws.write_text(ws.plan_path, "# 方案\n- 修改 Demo.java\n")

    # 1. 方案确认前拒绝提意见改代码
    ctx.db.update_task(tid, status=TaskStatus.WAIT_PLAN_APPROVAL.value, current_stage="analyze", workspace_dir=str(ws.dir))
    r_pre = client.post(f"/api/tasks/{tid}/code-feedback", json={"feedback": "把 a 改成 2"})
    assert r_pre.status_code == 409

    # 2. 已交付且原槽位已释放：空意见 400
    ctx.db.update_task(
        tid,
        status=TaskStatus.DELIVERED.value,
        current_stage="deliver",
        branch_name=br,
        repo_slot="",
        repo_path="",
        extra_context={"released_repo_slot": "slot1", "target_projects": ["trade_cloud"]},
    )
    r_empty = client.post(f"/api/tasks/{tid}/code-feedback", json={"feedback": "   "})
    assert r_empty.status_code == 400

    # 3. 验证分支不存在时回滚新锁的槽位（不留半锁）
    ctx.db.update_task(tid, branch_name="feature/missing-branch-xyz")
    ctx.runner.submit_code_feedback(tid, feedback="调整字段", fresh_session=True, sync=True)
    assert ctx.db.list_task_locked_slots(tid) == []
    assert ctx.db.get_task(tid)["status"] == TaskStatus.FAILED.value

    # 4. 恢复真实分支，通过 API 触发并同步走完 mock 全链路 → 自动重锁槽位检出原分支、切 unit_only、停在闸门 B
    ctx.db.update_task(
        tid,
        status=TaskStatus.DELIVERED.value,
        current_stage="deliver",
        branch_name=br,
        repo_slot="",
        repo_path="",
        extra_context={"released_repo_slot": "slot1", "target_projects": ["trade_cloud"]},
    )
    monkeypatch.setattr(
        ctx.runner,
        "submit_code_feedback",
        lambda task_id, *, feedback, fresh_session=True, retest_ids=None: ctx.runner._run_code_feedback(
            task_id, feedback=feedback, fresh_session=fresh_session
        ),
    )
    r_ok = client.post(
        f"/api/tasks/{tid}/code-feedback",
        json={"feedback": "1、把 a 改成 2\n2、补单测", "fresh_session": True, "selftest_mode": "unit_only"},
    )
    assert r_ok.status_code == 200, r_ok.text

    t_after = ctx.db.get_task(tid)
    assert t_after["status"] == TaskStatus.WAIT_MR_APPROVAL.value
    assert t_after["selftest_mode"] == "unit_only"
    assert t_after["repo_slot"] in ("slot1", "slot2")
    assert inspect_repo(t_after["repo_path"], cfg.git.ignored_untracked)["branch"] == br
    assert "released_repo_slot" not in (t_after.get("extra_context") or {})
    ev_types = [e["event_type"] for e in ctx.db.list_events(tid)]
    assert "REPOS_REBOUND" in ev_types
    assert "CODE_FEEDBACK_SUBMITTED" in ev_types
    assert "SELFTEST_MODE_CHANGED" in ev_types

    # 5. 已取消任务拒绝
    ctx.db.update_task(tid, status=TaskStatus.CANCELLED.value)
    assert client.post(f"/api/tasks/{tid}/code-feedback", json={"feedback": "再改一次"}).status_code == 409


def test_dingtalk_code_feedback_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    cfg = _make_app_cfg(tmp_path, slot1, slot2)
    app = create_app(cfg)
    ctx = app.state.ctx
    bot = DingTalkControlPoller(
        cfg, ctx.db, ctx.runner, ShaniuNotifier(cfg), ctx.repo_pool, ctx.mr_poller
    )
    task = ctx.db.create_task(
        zentao_id="18980",
        item_type="task",
        zentao_url="https://zentao.example.com/zentao/task-view-18980.html",
        title="FBA 货件 Prime 日期",
        project="trade_cloud",
        selftest_mode="auto_local",
    )
    tid = task["id"]

    # 方案阶段拦截
    ctx.db.update_task(tid, status=TaskStatus.WAIT_PLAN_APPROVAL.value, current_stage="analyze")
    assert "尚未进入编码阶段" in bot.handle_command(text="#18980 改代码 改成 2")

    # 进入已交付后支持 `#单号 改代码 unit_only <问题清单>`
    ctx.db.update_task(
        tid,
        status=TaskStatus.DELIVERED.value,
        current_stage="deliver",
        branch_name="feature/mengtian/task-18980-prime",
    )
    captured: List[Dict[str, Any]] = []
    monkeypatch.setattr(
        ctx.runner,
        "submit_code_feedback",
        lambda task_id, **kw: captured.append({"task_id": task_id, **kw}),
    )
    assert "请填写修改意见" in bot.handle_command(text="#18980 改代码")

    rep = bot.handle_command(text="#18980 改代码 仅单测 1、日期空值别覆盖原值")
    assert "已收到代码修改意见" in rep and "unit_only" in rep
    assert ctx.db.get_task(tid)["selftest_mode"] == "unit_only"
    assert len(captured) == 1
    assert captured[0]["task_id"] == tid
    assert captured[0]["fresh_session"] is True
    assert "日期空值别覆盖原值" in captured[0]["feedback"]
    bot.stop()


def test_legacy_failed_selftest_blocks_web_dingtalk_and_forced_delivery(tmp_path):
    from mt_pipeline.selftest_progress import set_item

    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    cfg = _make_app_cfg(tmp_path, slot1, slot2)
    cfg.dingtalk_control.allow_group_deliver = True
    app = create_app(cfg)
    ctx = app.state.ctx
    client = TestClient(app)
    bot = DingTalkControlPoller(cfg, ctx.db, ctx.runner, ShaniuNotifier(cfg), ctx.repo_pool, ctx.mr_poller)
    task = ctx.db.create_task(zentao_id="20394", item_type="bug", zentao_url="https://example.org/20394",
                              title="旧页面保存", project="trade_cloud", selftest_mode="auto_local")
    tid = task["id"]
    ws = TaskWorkspace(tmp_path / "ws", tmp_path / "ws" / "bugs" / "20394-test")
    set_item(ws.selftest_progress_path, "1.1", "pass")
    set_item(ws.selftest_progress_path, "3.4", "fail", "旧页覆盖")
    ws.write_text(ws.selftest_report_path, "业务验证失败")
    task = ctx.db.update_task(tid, status="WAIT_REVIEW_DECISION", current_stage="review",
                              repo_slot="slot1", repo_path=str(slot1), workspace_dir=str(ws.dir))
    url = f"/api/tasks/{tid}"
    assert client.get(url).json()["task"]["selftest_gate"]["status"] == "fail"
    for endpoint, data in [
        ("review-decision", {"decision": "ignore"}),
        ("review-decision", {"decision": "fix", "selftest_mode": "unit_only"}),
        ("code-feedback", {"feedback": "核实", "selftest_mode": "unit_only"}),
        ("mr-watch/fix", {"note_ids": [1], "selftest_mode": "unit_only"}),
        ("retry", {"stage": "draft_mr"}), ("retry", {"stage": "deliver"}),
    ]:
        response = client.post(f"{url}/{endpoint}", json=data)
        assert response.status_code == 409 and "3.4" in response.json()["detail"], (endpoint, response.text)
    assert "3.4" in bot._cmd_review_decision(task, "ignore", "")
    assert ctx.db.get_task(tid)["selftest_mode"] == "auto_local"
    task = ctx.db.update_task(tid, status="FAILED", current_stage="selftest")
    assert client.post(url + "/confirm-selftest", json={"evidence_note": "通过", "passed": True}).status_code == 409
    response = client.post(url + "/approve-mr", json={"files": ["README.md"], "force_ignore_pow": True,
                                                       "force_reason": "强制交付"})
    assert response.status_code == 409 and "3.4" in response.json()["detail"]
    assert "3.4" in bot._cmd_deliver_mr(task, dry_run_only=False, force_ignore_pow=True)
    assert not ctx.db.list_step_runs(tid)
    bot.stop()


def test_manual_retest_ids_are_validated_and_forwarded(tmp_path, monkeypatch):
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    cfg = _make_app_cfg(tmp_path, slot1, slot2)
    app = create_app(cfg)
    ctx = app.state.ctx
    client = TestClient(app)
    ws = TaskWorkspace(tmp_path / "ws", tmp_path / "ws" / "tasks" / "20001-retest")
    ws.write_text(ws.review_report_path, "NEEDS_FIX\n- [P1 高风险] 空值覆盖\n- [P2 建议] 命名")
    tid = ctx.db.create_task(zentao_id="20001", item_type="task", zentao_url="", title="复测范围",
                             project="trade_cloud", selftest_mode="auto_local")["id"]
    ctx.db.update_task(
        tid, status="WAIT_REVIEW_DECISION", current_stage="review", workspace_dir=str(ws.dir),
        repo_slot="slot1", repo_path=str(slot1), branch_name="master",
        extra_context={
            "validation_cases": [{"id": i, "scenario": i, "title": i} for i in ("1.1", "2.1", "3.1")],
            "selftest_gate": {"status": "fail", "detail": "2.1 失败", "failed_ids": ["2.1"]},
        },
    )
    sent: List[Dict[str, Any]] = []
    monkeypatch.setattr(ctx.runner, "submit_code_feedback", lambda task_id, **kw: sent.append(kw))
    assert len(client.get(f"/api/tasks/{tid}").json()["task"]["review_issues"]) == 2

    def submit(ids):
        return client.post(f"/api/tasks/{tid}/code-feedback", json={"feedback": "修空值", "retest_ids": ids})

    unknown, missing = submit(["2.1", "9.9"]), submit(["1.1"])
    assert unknown.status_code == 400 and "9.9" in unknown.json()["detail"]
    assert missing.status_code == 400 and "2.1" in missing.json()["detail"]
    assert not sent
    assert submit(["2.1", "3.1"]).status_code == 200 and submit([]).status_code == 200
    assert [kw["retest_ids"] for kw in sent] == [["2.1", "3.1"], []]
