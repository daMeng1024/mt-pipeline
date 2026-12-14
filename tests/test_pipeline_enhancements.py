"""针对 5 项流水线增强的单元与端到端测试：
1. MR 评审意见闭环（批量打包、静默防抖、运行中不打断、retries/escalateAfter/预算三重熔断、合并后停监听）；
2. 本机项目契约与交付证明（Proof of Work）核验；
3. 跨阶段清上下文（Fresh Context）策略与第 2 轮构建自动切新会话；
4. 需求覆盖与范围漂移（Drift Check）预检与审查判定；
5. 单阶段/单任务费用熔断与跨单并发改同文件冲突预警。
"""

from __future__ import annotations

import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    PipelineBehaviorConfig,
    ProductQAConfig,
    ProjectHarnessConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.db import Database
from mt_pipeline.engines import EngineResult, build_engine_command
from mt_pipeline.gates import (
    check_scope_drift,
    detect_cross_task_file_conflicts,
    evaluate_proof_of_work,
    parse_review_verdict,
)
from mt_pipeline.mr_watch import (
    MrReviewPoller,
    MrWatchError,
    evaluate_mr_watch_escalation,
    fetch_mr_review_comments,
    format_mr_comments_for_fix,
    init_mr_watch_state,
    is_within_quiet_window,
)
from mt_pipeline.prompts import build_review_prompt, render_project_harness_block
from mt_pipeline.workspace import TaskWorkspace


def _init_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "t@e.cn"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "t"], check=True)
    (repo_dir / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)


def _make_test_config(tmp_path: Path, repo_dir: Path, **kwargs: Any) -> AppConfig:
    mock_engines = {
        k: StageEngineConfig(engine="mock", readonly=(k in ("analyze", "review", "draft_mr")))
        for k in ("analyze", "implement", "selftest", "review", "draft_mr")
    }
    return AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            mr_create_script=str(tmp_path / "fake-mr.sh"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=kwargs.get("mr_watch", MrWatchConfig(enabled=False, max_retries=2, escalate_after_min=60)),
        pipeline=kwargs.get("pipeline", PipelineBehaviorConfig(max_task_cost_usd=8.0)),
        engines=mock_engines,
        repo_pool=[RepoPoolEntry(name="slot1", project="trade_cloud", path=str(repo_dir))],
    )


# ==================== 1. 范围漂移 & 审查判定 ====================

def test_scope_drift_and_review_verdict_blocking() -> None:
    plan_md = """
## 最小改动方案
1. 修改 `OrderService.java` 和 `OrderMapper.xml`
"""
    changed = [
        "trade-module/src/main/java/com/example/OrderService.java",
        "trade-module/src/test/java/com/example/OrderServiceTest.java",
        "trade-module/src/main/java/com/example/UnrelatedHelper.java",
    ]
    drift = check_scope_drift(plan_md, changed)
    assert drift["has_plan_files"] is True
    assert drift["out_of_scope_files"] == [
        "trade-module/src/main/java/com/example/UnrelatedHelper.java"
    ]

    v_missing = parse_review_verdict(
        "PASS\n\n## 需求覆盖对照\n- 需求1 [已覆盖]\n- 需求2 [缺失] 缺少导出字段"
    )
    assert v_missing.verdict == "NEEDS_FIX"
    assert v_missing.needs_decision is True
    assert v_missing.missing_req_count == 1

    v_oos = parse_review_verdict(
        "PASS\n\n## 改动范围核对\n- UnrelatedHelper.java [越界-阻断] 与本单无关的格式化"
    )
    assert v_oos.verdict == "NEEDS_FIX"
    assert v_oos.needs_decision is True
    assert v_oos.scope_drift_count == 1


# ==================== 2. 本机项目契约 & 交付证明（PoW） ====================

def test_project_harness_prompt_and_proof_of_work(tmp_path: Path) -> None:
    cfg = AppConfig(
        projects={
            "custom_proj": ProjectHarnessConfig(
                build_mode="custom",
                use_build_queue=True,
                default_test_cmd="npm run test",
                local_start_script="/opt/start.sh",
                health_url="http://localhost:8080/health",
                rules=["规则A：禁止修改公共底座"],
            )
        }
    )
    block = render_project_harness_block(cfg, "custom_proj")
    assert "/opt/start.sh" in block
    assert "规则A：禁止修改公共底座" in block

    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="9001", title="测试PoW", project="trade_cloud")
    ws.write_text(ws.build_test_report_path, "# 报告\n- 结论：**PASS 通过**\n")
    ws.write_text(ws.selftest_report_path, "# 自测\n- 验证通过 traceUUID=ABC-123\n")
    ws.write_text(ws.review_report_path, "PASS\n\n无阻断问题\n")
    ws.write_text(
        ws.zentao_note_path,
        "【需人工处理】\n无\n【测试】\n验证主路径通过\n【MR】\ndev：{{DEV_MR}}\n",
    )
    task = {"selftest_mode": "auto_local"}
    pow_ok = evaluate_proof_of_work(task, ws)
    assert pow_ok["overall"] == "pass"
    assert pow_ok["has_blocking_issues"] is False

    # 塞入测试库 DML SQL 与疑似明文 token -> 红灯拦截
    ws.write_text(
        ws.zentao_note_path,
        "【需人工处理】\n无\n【测试】\nUPDATE order_info SET status=1 WHERE id=99;\nBearer abcdefghijklmnop123456\n【MR】\n{{DEV_MR}}\n",
    )
    pow_bad = evaluate_proof_of_work(task, ws)
    assert pow_bad["overall"] == "fail"
    assert pow_bad["has_blocking_issues"] is True
    zt_item = next(x for x in pow_bad["items"] if x["key"] == "zentao_note")
    assert zt_item["status"] == "fail"
    assert "DML" in zt_item["detail"]
    assert "脱敏" in zt_item["detail"]


# ==================== 3. 费用参数 & 跨单文件冲突预警 ====================

def test_claude_budget_flag_and_cross_task_conflicts(tmp_path: Path) -> None:
    cmd = build_engine_command(
        StageEngineConfig(engine="claude", readonly=False, max_budget_usd=2.5),
        prompt="hi",
        cwd=tmp_path,
    )
    assert "--max-budget-usd" in cmd.cmd
    idx = cmd.cmd.index("--max-budget-usd")
    assert cmd.cmd[idx + 1] == "2.5"

    db = Database(tmp_path / "mt.db")
    t1 = db.create_task(
        zentao_id="1001", item_type="task", zentao_url="", title="单A", project="trade_cloud"
    )
    db.update_task(
        t1["id"],
        status="IMPLEMENTING",
        extra_context={"touched_files": ["src/main/java/OrderService.java", "modA/pom.xml"]},
    )
    t2 = db.create_task(
        zentao_id="1002", item_type="task", zentao_url="", title="单B", project="trade_cloud"
    )
    # 同类名撞车应预警，不同模块 pom.xml 不误报
    conflicts = detect_cross_task_file_conflicts(
        db,
        current_task_id=t2["id"],
        project="trade_cloud",
        candidate_files=["OrderService.java", "modB/pom.xml"],
    )
    assert len(conflicts) == 1
    assert conflicts[0]["zentao_id"] == "1001"
    assert conflicts[0]["overlap_files"] == ["OrderService.java"]


# ==================== 4. MR 评审意见闭环：多条合并 + 防抖 + 熔断 ====================

def test_mr_watch_batching_debounce_and_escalation(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_glab(endpoint: str, timeout: int = 25, **kwargs: Any) -> Any:
        if endpoint.endswith("/merge_requests/88"):
            return {"iid": 88, "state": "opened", "target_branch": "dev", "web_url": "https://gl/mr/88"}
        if "/discussions" in endpoint:
            return [
                {
                    "id": "d1",
                    "notes": [
                        {"id": 1, "system": True, "body": "assigned", "author": {"username": "sys"}},
                        {"id": 2, "system": False, "body": "我自己回的", "author": {"username": "devuser"}},
                        {"id": 3, "system": False, "resolvable": True, "resolved": True, "body": "已解决", "author": {"username": "reviewer1"}},
                        {
                            "id": 10,
                            "system": False,
                            "resolvable": True,
                            "resolved": False,
                            "body": "这里判空缺失",
                            "author": {"username": "reviewer1", "name": "审核人"},
                            "position": {"new_path": "OrderService.java", "new_line": 42},
                            "created_at": "2026-12-12T06:00:00Z",
                        },
                        {
                            "id": 11,
                            "system": False,
                            "resolvable": True,
                            "resolved": False,
                            "body": "事务传播级别改成 REQUIRED",
                            "author": {"username": "reviewer1", "name": "审核人"},
                            "position": {"new_path": "OrderService.java", "new_line": 88},
                            "created_at": "2026-12-12T06:01:00Z",
                        },
                    ],
                }
            ]
        return {}

    monkeypatch.setattr("mt_pipeline.mr_watch._run_glab_api", fake_glab)
    mrs, comments = fetch_mr_review_comments(
        "root/trade_cloud",
        [{"iid": 88, "target": "dev", "web_url": "https://gl/mr/88", "state": "opened"}],
        self_username="devuser",
        seen_note_ids=[],
    )
    assert len(mrs) == 1 and mrs[0]["state"] == "opened"
    assert [c["note_id"] for c in comments] == [10, 11]
    formatted = format_mr_comments_for_fix(comments)
    assert "共聚合 2 条" in formatted
    assert "OrderService.java:42" in formatted and "OrderService.java:88" in formatted

    # 静默防抖：最新评论 06:01:00Z，当前 06:02:00Z (<180s) -> 等待；06:05:00Z (>=180s) -> 放行
    in_q, rem = is_within_quiet_window(
        comments, 180, now=datetime(2026, 12, 12, 6, 2, 0, tzinfo=timezone.utc)
    )
    assert in_q is True and rem == 120
    in_q2, rem2 = is_within_quiet_window(
        comments, 180, now=datetime(2026, 12, 12, 6, 5, 0, tzinfo=timezone.utc)
    )
    assert in_q2 is False and rem2 == 0

    # 熔断：retries 上限 / escalateAfter 超时 / 总预算超限
    cfg = AppConfig(
        mr_watch=MrWatchConfig(max_retries=2, escalate_after_min=60),
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=5.0),
    )
    esc1, r1 = evaluate_mr_watch_escalation(cfg, {"total_cost_usd": 1.0}, {"fix_rounds": 2})
    assert esc1 is True and "最大轮次上限" in r1

    old_start = (datetime.now(timezone.utc) - timedelta(minutes=75)).isoformat()
    esc2, r2 = evaluate_mr_watch_escalation(
        cfg, {"total_cost_usd": 1.0}, {"fix_rounds": 1, "first_triggered_at": old_start}
    )
    assert esc2 is True and "escalateAfter" in r2

    esc3, r3 = evaluate_mr_watch_escalation(
        cfg, {"total_cost_usd": 5.5}, {"fix_rounds": 0}
    )
    assert esc3 is True and "费用熔断" in r3


# ==================== 5. 端到端：Fresh Context、预算熔断与 MR 半自动批量修复 ====================

def test_e2e_fresh_context_budget_fuse_and_mr_watch_batch_fix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_dir = tmp_path / "repo"
    _init_git_repo(repo_dir)
    cfg = _make_test_config(
        tmp_path,
        repo_dir,
        mr_watch=MrWatchConfig(enabled=False, auto_fix=False, max_retries=1, escalate_after_min=60),
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=3.0),
    )
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    # 创建任务并跑到闸门 A
    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-7788",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "测试五项增强",
            "manual_desc": "验证清上下文、预算熔断和MR闭环",
            "auto_start": False,
        },
    )
    tid = resp.json()["task"]["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)
    ctx.runner.approve_plan_and_continue(tid, sync=True)
    assert ctx.db.get_task(tid)["status"] == "WAIT_MR_APPROVAL"

    # 验证单任务总预算硬熔断 + 临时提额恢复
    ctx.db.add_task_cost(tid, 3.5)
    with pytest.raises(RuntimeError, match="单任务总预算硬熔断"):
        ctx.runner._check_task_budget_fuse(tid, "implement")

    r_budget = client.post(f"/api/tasks/{tid}/budget", json={"max_task_cost_usd": 10.0})
    assert r_budget.status_code == 200
    ctx.runner._check_task_budget_fuse(tid, "implement")  # 提额后放行

    # 模拟已交付并登记 MR Watch，拉到 2 条新评论，验证半自动打包修复且采用 Fresh Context
    ctx.db.update_task(
        tid,
        status="DELIVERED",
        extra_context={
            **(ctx.db.get_task(tid).get("extra_context") or {}),
            "mr_watch": init_mr_watch_state(
                "root/trade_cloud",
                [{"iid": 99, "target": "dev", "web_url": "https://gl/mr/99", "state": "opened"}],
            ),
        },
    )
    monkeypatch.setattr("mt_pipeline.mr_watch.get_self_gitlab_username", lambda *a, **kw: "devuser")
    monkeypatch.setattr(
        "mt_pipeline.mr_watch.fetch_mr_review_comments",
        lambda *a, **kw: (
            [{"iid": 99, "target": "dev", "web_url": "https://gl/mr/99", "state": "opened"}],
            [
                {
                    "note_id": 501,
                    "mr_iid": 99,
                    "mr_target": "dev",
                    "mr_url": "https://gl/mr/99",
                    "author": "审核人",
                    "body": "注释补一下",
                    "file_path": "Foo.java",
                    "line": 12,
                    "created_at": "2026-12-12T06:00:00Z",
                },
                {
                    "note_id": 502,
                    "mr_iid": 99,
                    "mr_target": "dev",
                    "mr_url": "https://gl/mr/99",
                    "author": "审核人",
                    "body": "空集合提前返回",
                    "file_path": "Foo.java",
                    "line": 30,
                    "created_at": "2026-12-12T06:00:20Z",
                },
            ],
        ),
    )

    poll_r = client.post(f"/api/tasks/{tid}/mr-watch/poll")
    assert poll_r.status_code == 200
    assert poll_r.json()["new_count"] == 2
    assert poll_r.json()["auto_triggered"] is False  # 半自动绝不擅自启动

    # 记录 _execute_ai_step 的 resume_session_id 以验证 Fresh Context
    captured_resumes: List[Any] = []
    orig_exec = ctx.runner._execute_ai_step

    def spy_exec(*args: Any, **kwargs: Any):
        if kwargs.get("stage") == "implement":
            captured_resumes.append(kwargs.get("resume_session_id"))
        return orig_exec(*args, **kwargs)

    monkeypatch.setattr(ctx.runner, "_execute_ai_step", spy_exec)

    # 人工触发合并修复（一次性消费 2 条评论，且停在闸门 B，不自动 push）
    fix_r = client.post(
        f"/api/tasks/{tid}/mr-watch/fix",
        json={"extra_note": "请一并处理", "fresh_session": True},
    )
    assert fix_r.status_code == 200
    assert fix_r.json()["consumed_count"] == 2
    ctx.runner.wait_for_idle(tid, timeout=15)

    assert captured_resumes == [None]  # 确认开了新会话（Fresh Context）
    assert ctx.db.get_task(tid)["status"] == "WAIT_MR_APPROVAL"

    # 再来一条评论时，因 max_retries=1 已用完，应触发熔断拦截（409），勾选 override_escalation 才放行
    extra_now = dict(ctx.db.get_task(tid).get("extra_context") or {})
    extra_now["mr_watch"]["pending_comments"] = [
        {"note_id": 503, "mr_iid": 99, "mr_target": "dev", "author": "审核人", "body": "再改下命名", "created_at": "2026-12-12T06:10:00Z"}
    ]
    ctx.db.update_task(tid, extra_context=extra_now)

    blocked_r = client.post(f"/api/tasks/{tid}/mr-watch/fix", json={"override_escalation": False})
    assert blocked_r.status_code == 409
    assert "熔断升级" in blocked_r.json()["detail"]

    override_r = client.post(f"/api/tasks/{tid}/mr-watch/fix", json={"override_escalation": True})
    assert override_r.status_code == 200
    ctx.runner.wait_for_idle(tid, timeout=15)
    assert ctx.db.get_task(tid)["status"] == "WAIT_MR_APPROVAL"
