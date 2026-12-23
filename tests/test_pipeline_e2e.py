"""完整端到端状态机与 FastAPI 审批流闭环测试（零 AI 额度、零真实外部副作用）。"""

from __future__ import annotations

import stat
import subprocess
from pathlib import Path

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    NotificationsConfig,
    PathsConfig,
    RepoPoolEntry,
    StageEngineConfig,
)


def _init_temp_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@local"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)


def _create_fake_mr_script(path: Path, record_file: Path) -> None:
    path.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f'echo "$@" >> "{record_file}"\n'
        'if [[ "$*" == *"--dry-run"* ]]; then\n'
        '  echo "首次提 MR: 是"\n'
        '  echo "计划新建: dev MR + master Draft MR"\n'
        "else\n"
        '  echo "OK: dev MR https://gitlab.example.com/demo/-/merge_requests/1"\n'
        '  echo "OK: master Draft MR https://gitlab.example.com/demo/-/merge_requests/2"\n'
        "fi\n",
        encoding="utf-8",
    )
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def test_full_pipeline_lifecycle_with_gates(tmp_path: Path) -> None:
    repo = tmp_path / "trade_cloud_mock"
    _init_temp_git_repo(repo)
    ws_root = tmp_path / "agent-workspace"
    fake_mr_script = tmp_path / "fake-mr-create.sh"
    mr_invocations = tmp_path / "mr-calls.log"
    _create_fake_mr_script(fake_mr_script, mr_invocations)

    mock_stages = {
        k: StageEngineConfig(engine="mock", readonly=(k in ("analyze", "review", "draft_mr")))
        for k in ("analyze", "implement", "selftest", "review", "draft_mr")
    }
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(ws_root),
            mr_create_script=str(fake_mr_script),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines=mock_stages,
        repo_pool=[
            RepoPoolEntry(name="trade_cloud_mock", project="trade_cloud", path=str(repo))
        ],
    )

    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    # 1. 录单（离线跳过禅道拉取），自动推进到闸门 A
    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-18999",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "测试端到端流水台",
            "manual_desc": "验证接单->方案->审批->编码->自测->审查->MR交付闭环",
            "auto_start": True,
        },
    )
    assert resp.status_code == 200
    task_id = resp.json()["task"]["id"]
    runner.wait_for_idle(task_id, timeout=10)

    detail = client.get(f"/api/tasks/{task_id}").json()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    # 只读阶段（1.接单 -> 2.解读 -> 3.方案）免独占锁，不提前霸占仓库槽位
    assert detail["task"]["repo_slot"] is None
    repos_at_plan = client.get("/api/repos").json()["repos"]
    assert repos_at_plan[0]["lock_task_id"] is None
    assert "实施方案" in detail["artifacts"]["plan_md"]

    # 2. 闸门 A 多轮续聊（复用原 session_id）
    first_sid = detail["task"]["session_map"]["analyze"]
    r_chat = client.post(
        f"/api/tasks/{task_id}/chat-plan",
        json={"message": "1. TikTok 保持 5 天；2. 水印不改"},
    )
    assert r_chat.status_code == 200
    runner.wait_for_idle(task_id, timeout=10)
    detail = client.get(f"/api/tasks/{task_id}").json()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert detail["task"]["session_map"]["analyze"] == first_sid
    assert "原会话续聊" in detail["artifacts"]["plan_md"]
    assert len(detail["messages"]) >= 2

    # 3. 闸门 A 批准方案 -> 自动推进编码、自测、独立审查、起草 MR，停在闸门 B
    r_app = client.post(
        f"/api/tasks/{task_id}/approve-plan",
        json={"extra_instructions": "保持最小改动", "test_schema_ready": True},
    )
    assert r_app.status_code == 200
    runner.wait_for_idle(task_id, timeout=10)

    detail = client.get(f"/api/tasks/{task_id}").json()
    assert detail["task"]["status"] == "WAIT_MR_APPROVAL"
    assert detail["task"]["repo_slot"] == "trade_cloud_mock"
    assert detail["task"]["extra_context"]["test_schema_ready"] is True
    assert detail["task"]["extra_context"]["validation_cases"] == [
        {"id": "1.1", "scenario": "主流程", "title": "操作成功"}
    ]
    assert detail["task"]["selftest_gate"]["status"] == "pass"
    assert "自测报告" in detail["artifacts"]["selftest_report_md"]
    assert "PASS" in detail["artifacts"]["review_report_md"]
    assert "首次提 MR: 是" in detail["artifacts"]["mr_draft"]["dry_run_output"]
    changed_paths = [f["path"] for f in detail["changed_files"]]
    assert ".mt-mock-18999.txt" in changed_paths

    # 4. 闸门 B 安全拦截：未勾选任何文件时必须 400 拒绝
    r_empty = client.post(
        f"/api/tasks/{task_id}/approve-mr",
        json={"files": [], "write_zentao_note": True},
    )
    assert r_empty.status_code == 400

    # 5. 闸门 B 勾选文件批准交付 -> 调用 fake mr-create.sh 完成闭环
    r_del = client.post(
        f"/api/tasks/{task_id}/approve-mr",
        json={
            "files": [".mt-mock-18999.txt"],
            "write_zentao_note": True,
        },
    )
    assert r_del.status_code == 200
    runner.wait_for_idle(task_id, timeout=10)

    detail = client.get(f"/api/tasks/{task_id}").json()
    assert detail["task"]["status"] == "DELIVERED"
    assert "merge_requests/1" in detail["artifacts"]["deliver_result"]
    # 验证已真正 git add 指定文件且未误删任务产物，agent-workspace README 更新为 delivered
    readme_text = (Path(detail["task"]["workspace_dir"]) / "README.md").read_text(encoding="utf-8")
    assert "status: delivered" in readme_text

    # 6. 验证仓库池锁可手工释放
    r_rel = client.post("/api/repos/trade_cloud_mock/release")
    assert r_rel.status_code == 200
    repos = client.get("/api/repos").json()["repos"]
    assert repos[0]["lock_task_id"] is None


def test_permission_denial_blocks_pipeline(tmp_path: Path, monkeypatch) -> None:
    """当引擎上报 permission_denials 时，必须立即中断并标 FAILED，绝不假绿灯进入下一步。"""
    from mt_pipeline.engines import EngineResult

    repo = tmp_path / "trade_cloud_mock"
    _init_temp_git_repo(repo)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines={
            k: StageEngineConfig(engine="mock")
            for k in ("analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[
            RepoPoolEntry(name="trade_cloud_mock", project="trade_cloud", path=str(repo))
        ],
    )
    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-18998",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "权限拦截中断测试",
            "auto_start": True,
        },
    )
    task_id = resp.json()["task"]["id"]
    runner.wait_for_idle(task_id, timeout=10)
    assert client.get(f"/api/tasks/{task_id}").json()["task"]["status"] == "WAIT_PLAN_APPROVAL"

    # 模拟 implement 阶段虽然 exit_code=0 但有 Bash 权限被拦截
    import mt_pipeline.runner as runner_mod

    def fake_denied_engine(*args, **kwargs):
        return EngineResult(
            exit_code=0,
            output_text="未执行编译",
            command_display="claude -p ...",
            log_path=str(tmp_path / "denied.log"),
            permission_denials=["Bash(command=build-queue.sh run ...)"],
        )

    monkeypatch.setattr(runner_mod, "run_engine", fake_denied_engine)

    r_app = client.post(f"/api/tasks/{task_id}/approve-plan", json={})
    assert r_app.status_code == 200
    runner.wait_for_idle(task_id, timeout=10)

    detail = client.get(f"/api/tasks/{task_id}").json()
    assert detail["task"]["status"] == "FAILED"
    assert detail["task"]["current_stage"] == "implement"
    assert "权限被拦截" in detail["task"]["error_message"]
    assert "build-queue.sh" in detail["task"]["error_message"]
    # 确认没有假绿灯继续执行 selftest / review / draft_mr
    stages_ran = [r["stage"] for r in detail["step_runs"]]
    assert "selftest" not in stages_ran
    assert "review" not in stages_ran


def test_db_migration_and_review_p0_autofix_and_manual_selftest(
    tmp_path: Path, monkeypatch
) -> None:
    """覆盖：旧版 DB 平滑迁移 + manual_local 人工自测确认 + BUILD_TEST 自动续聊修复 + REVIEW P0 阻断与回炉。"""
    import sqlite3
    from mt_pipeline.db import Database
    from mt_pipeline.engines import EngineResult
    from mt_pipeline.gates import BuildTestGateResult
    import mt_pipeline.runner as runner_mod

    # 1. 构造旧版无新列的 tasks/step_runs 表，验证在线平滑迁移不丢数据
    db_file = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_file))
    conn.executescript(
        """
        CREATE TABLE tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            zentao_id TEXT NOT NULL,
            item_type TEXT NOT NULL DEFAULT 'task',
            zentao_url TEXT NOT NULL DEFAULT '',
            title TEXT NOT NULL DEFAULT '',
            project TEXT NOT NULL DEFAULT 'trade_cloud',
            status TEXT NOT NULL DEFAULT 'QUEUED',
            current_stage TEXT NOT NULL DEFAULT 'intake',
            repo_slot TEXT, repo_path TEXT, branch_name TEXT, workspace_dir TEXT,
            user_notes TEXT NOT NULL DEFAULT '',
            zentao_json TEXT NOT NULL DEFAULT '{}',
            engine_overrides_json TEXT NOT NULL DEFAULT '{}',
            extra_context_json TEXT NOT NULL DEFAULT '{}',
            error_message TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        INSERT INTO tasks(zentao_id, title, created_at, updated_at)
        VALUES ('16320', '历史遗留任务', '2026-12-10 18:00:00', '2026-12-10 18:00:00');
        """
    )
    conn.commit()
    conn.close()

    migrated_db = Database(db_file)
    legacy_task = migrated_db.get_task(1)
    assert legacy_task is not None and legacy_task["zentao_id"] == "16320"
    assert legacy_task["selftest_mode"] == "auto_local"

    # 2. 完整演练 BUILD_TEST 自动修复(1次) + manual_local + REVIEW P0 阻断 -> fix 回炉 -> PASS
    repo = tmp_path / "trade_cloud_mock"
    _init_temp_git_repo(repo)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(db_file),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines={
            k: StageEngineConfig(engine="mock")
            for k in ("analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[
            RepoPoolEntry(name="trade_cloud_mock", project="trade_cloud", path=str(repo))
        ],
    )
    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    build_calls = {"n": 0}

    def fake_build_gate(*args, **kwargs):
        build_calls["n"] += 1
        if build_calls["n"] == 1:
            return BuildTestGateResult(
                passed=False,
                skipped=False,
                command_display="mvn test",
                exit_code=1,
                summary="首次编译失败(模拟)",
                output_tail="COMPILATION ERROR: missing semicolon",
                report_markdown="# BUILD FAILED\n",
            )
        return BuildTestGateResult(
            passed=True,
            skipped=False,
            command_display="mvn test",
            exit_code=0,
            tests_run=3,
            summary="第2次编译单测通过",
            report_markdown="# BUILD PASS (3 tests)\n",
        )

    monkeypatch.setattr(runner_mod, "run_build_and_test_gate", fake_build_gate)

    real_run_engine = runner_mod.run_engine
    review_calls = {"n": 0}

    def wrapped_engine(engine_cfg, *, stage, workspace, **kwargs):
        if stage == "review":
            review_calls["n"] += 1
            if review_calls["n"] == 1:
                md = "NEEDS_FIX\n\n- [P0 阻断] `Foo.java:10` 空指针未判空"
                workspace.write_text(workspace.review_report_path, md)
                return EngineResult(
                    exit_code=0,
                    output_text=md,
                    command_display="mock-review",
                    log_path=str(kwargs["log_file"]),
                )
        return real_run_engine(engine_cfg, stage=stage, workspace=workspace, **kwargs)

    monkeypatch.setattr(runner_mod, "run_engine", wrapped_engine)

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19001",
            "project": "trade_cloud",
            "selftest_mode": "manual_local",
            "skip_zentao_fetch": True,
            "manual_title": "完整门禁闭环验证",
            "auto_start": True,
        },
    )
    tid = resp.json()["task"]["id"]
    runner.wait_for_idle(tid, timeout=10)

    # 批准方案 -> BUILD_TEST 首次失败自动修复 -> 第 2 次通过 -> 停在 WAIT_MANUAL_SELFTEST
    client.post(f"/api/tasks/{tid}/approve-plan", json={})
    runner.wait_for_idle(tid, timeout=10)
    assert build_calls["n"] == 2
    assert client.get(f"/api/tasks/{tid}").json()["task"]["status"] == "WAIT_MANUAL_SELFTEST"

    # 人工确认自测通过 -> REVIEW 首次报 P0 -> 停在 WAIT_REVIEW_DECISION
    client.post(
        f"/api/tasks/{tid}/confirm-selftest",
        json={"evidence_note": "页面验证通过，traceUUID=T1", "passed": True},
    )
    runner.wait_for_idle(tid, timeout=10)
    assert client.get(f"/api/tasks/{tid}").json()["task"]["status"] == "WAIT_REVIEW_DECISION"

    # 选择 fix 回炉修复 -> 重跑 BUILD_TEST + manual_local -> 确认后 REVIEW PASS -> 到达 WAIT_MR_APPROVAL
    client.post(
        f"/api/tasks/{tid}/review-decision",
        json={"decision": "fix", "note": "补上判空"},
    )
    runner.wait_for_idle(tid, timeout=10)
    assert client.get(f"/api/tasks/{tid}").json()["task"]["status"] == "WAIT_MANUAL_SELFTEST"

    client.post(
        f"/api/tasks/{tid}/confirm-selftest",
        json={"evidence_note": "复测通过", "passed": True},
    )
    runner.wait_for_idle(tid, timeout=10)
    assert client.get(f"/api/tasks/{tid}").json()["task"]["status"] == "WAIT_MR_APPROVAL"


def test_zentao_inbox_scan_and_enqueue(tmp_path: Path, monkeypatch) -> None:
    import mt_pipeline.app as app_mod

    repo = tmp_path / "trade_cloud_mock"
    _init_temp_git_repo(repo)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "inbox.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines={
            k: StageEngineConfig(engine="mock")
            for k in ("analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[
            RepoPoolEntry(name="trade_cloud_mock", project="trade_cloud", path=str(repo))
        ],
    )

    monkeypatch.setattr(
        app_mod,
        "scan_assigned_to_me",
        lambda _cfg: {
            "account": "devuser",
            "total": 2,
            "bug_count": 1,
            "task_count": 1,
            "items": [
                {
                    "item_type": "bug",
                    "zentao_id": "20501",
                    "title": "入库单审核偶发重复",
                    "status": "active",
                    "pri": 2,
                    "severity": 2,
                    "deadline": "",
                    "opened_by": "qa1",
                    "assigned_to": "devuser",
                    "project_name": "OA",
                    "url": "https://zentao.example.com/zentao/bug-view-20501.html",
                    "suggested_project": "trade_cloud",
                },
                {
                    "item_type": "task",
                    "zentao_id": "18906",
                    "title": "【PDA仓储管理】外语化",
                    "status": "wait",
                    "pri": 3,
                    "severity": None,
                    "deadline": "",
                    "opened_by": "pm1",
                    "assigned_to": "devuser",
                    "project_name": "OA",
                    "url": "https://zentao.example.com/zentao/task-view-18906.html",
                    "suggested_project": "mobile-app",
                },
            ],
        },
    )

    app = create_app(cfg)
    client = TestClient(app)

    r1 = client.get("/api/zentao/inbox")
    assert r1.status_code == 200
    body = r1.json()
    assert body["bug_count"] == 1 and body["task_count"] == 1
    assert body["items"][0]["in_pipeline"] is False

    # 选入 1 条（auto_start=False 便于只测试入台与去重）
    r_enq = client.post(
        "/api/zentao/inbox/enqueue",
        json={
            "items": [
                {
                    "zentao_id": "20501",
                    "item_type": "bug",
                    "title": "入库单审核偶发重复",
                    "project": "trade_cloud",
                    "selftest_mode": "unit_only",
                }
            ],
            "auto_start": False,
        },
    )
    assert r_enq.status_code == 200
    assert len(r_enq.json()["created"]) == 1
    assert r_enq.json()["created"][0]["selftest_mode"] == "unit_only"

    # 再次拉取 inbox，20501 应标为 in_pipeline=True；再次入台应自动去重跳过
    r2 = client.get("/api/zentao/inbox").json()
    assert r2["items"][0]["in_pipeline"] is True
    assert r2["items"][1]["in_pipeline"] is False

    r_dup = client.post(
        "/api/zentao/inbox/enqueue",
        json={
            "items": [{"zentao_id": "20501", "item_type": "bug", "project": "trade_cloud"}],
            "auto_start": False,
        },
    )
    assert len(r_dup.json()["created"]) == 0
    assert len(r_dup.json()["skipped"]) == 1


def test_clarify_requirement_stage_auto_flow_and_non_destructive_refresh(
    tmp_path: Path,
) -> None:
    """覆盖：接单后自动跑『2.需求解读（大白话+Mermaid流程图）』-> 注入方案分析 -> 阅读页渲染 -> 后续阶段只读刷新解读不回退状态。"""
    from mt_pipeline.models import STAGE_ORDER
    from mt_pipeline.prompts import build_analyze_prompt
    from mt_pipeline.workspace import TaskWorkspace

    assert STAGE_ORDER[:3] == ["intake", "clarify", "analyze"]
    assert STAGE_ORDER[-2:] == ["deliver", "release"]
    assert len(STAGE_ORDER) == 10

    repo = tmp_path / "trade_cloud_mock"
    _init_temp_git_repo(repo)
    ws_root = tmp_path / "agent-workspace"

    # 故意在 engines 中不显式声明 clarify，验证其平滑继承 analyze 的 mock 引擎与只读约束
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(ws_root),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines={
            k: StageEngineConfig(
                engine="mock", readonly=(k in ("analyze", "review", "draft_mr"))
            )
            for k in ("analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[
            RepoPoolEntry(
                name="trade_cloud_mock", project="trade_cloud", path=str(repo)
            )
        ],
    )
    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-18813",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "【自拍图】新增视频制作的功能和FBA交期的展示",
            "manual_desc": "在自拍图列表增加发起视频制作按钮，并展示对应 FBA 交期信息",
            "auto_start": True,
        },
    )
    assert resp.status_code == 200
    task_id = resp.json()["task"]["id"]
    runner.wait_for_idle(task_id, timeout=10)

    detail = client.get(f"/api/tasks/{task_id}").json()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    stages_ran = [r["stage"] for r in reversed(detail["step_runs"])]
    assert stages_ran[:3] == ["intake", "clarify", "analyze"]

    req_md = detail["artifacts"]["requirement_md"]
    assert "几句大白话讲透" in req_md
    assert "```mermaid" in req_md
    assert "flowchart TD" in req_md
    assert "clarify" in detail["budget"]["stage_budgets"]

    # 验证需求解读内容会自动带入下一阶段 build_analyze_prompt
    task_row = app.state.ctx.db.get_task(task_id)
    assert task_row is not None
    ws = TaskWorkspace(ws_root, task_row["workspace_dir"])
    an_prompt = build_analyze_prompt(
        config=cfg, task=task_row, workspace=ws, repo_path=repo
    )
    assert "前置需求解读与业务流程图" in an_prompt
    assert "flowchart TD" in an_prompt

    # 验证独立阅读页 /api/tasks/{id}/docs/requirement 包含 Mermaid 渲染器与原文
    r_doc = client.get(f"/api/tasks/{task_id}/docs/requirement")
    assert r_doc.status_code == 200
    assert "mermaid.min.js" in r_doc.text
    assert "需求解读" in r_doc.text

    # 推进到闸门 B（WAIT_MR_APPROVAL）后，测试只读刷新 clarify 不会冲掉 WAIT_MR_APPROVAL 状态
    r_app = client.post(
        f"/api/tasks/{task_id}/approve-plan", json={"selftest_mode": "unit_only"}
    )
    assert r_app.status_code == 200
    runner.wait_for_idle(task_id, timeout=10)
    assert client.get(f"/api/tasks/{task_id}").json()["task"]["status"] == "WAIT_MR_APPROVAL"

    # 手工编辑保存 requirement.md
    r_save = client.put(
        f"/api/tasks/{task_id}/requirement",
        json={"content": "# 手工微调版需求解读\n\n```mermaid\nflowchart LR\n  A[\"开始\"] --> B[\"结束\"]\n```"},
    )
    assert r_save.status_code == 200
    assert "手工微调版需求解读" in client.get(f"/api/tasks/{task_id}").json()["artifacts"]["requirement_md"]

    # 在闸门 B 触发只读重生成 clarify（also_reanalyze=False），完成后任务仍停在 WAIT_MR_APPROVAL
    r_clar = client.post(
        f"/api/tasks/{task_id}/clarify",
        json={"feedback": "补充说明 FBA 交期为空时显示横杠", "also_reanalyze": False},
    )
    assert r_clar.status_code == 200
    runner.wait_for_idle(task_id, timeout=10)
    detail_after = client.get(f"/api/tasks/{task_id}").json()
    assert detail_after["task"]["status"] == "WAIT_MR_APPROVAL"
    assert detail_after["task"]["current_stage"] == "draft_mr"
    assert "几句大白话讲透" in detail_after["artifacts"]["requirement_md"]
