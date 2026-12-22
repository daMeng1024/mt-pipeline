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
    from mt_pipeline.selftest_progress import set_item

    set_item(ws.selftest_progress_path, "1.1", "pass", "traceUUID=ABC-123")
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
                            "id": 4,
                            "system": False,
                            "resolvable": False,
                            "resolved": None,
                            "body": "已审核，未发现阻断问题，建议合并。",
                            "author": {"username": "reviewer1", "name": "审核人"},
                            "created_at": "2026-12-12T05:59:00Z",
                        },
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
                        {
                            "id": 12,
                            "system": False,
                            "resolvable": True,
                            "resolved": False,
                            "body": "用本人账号发起的未解决审查意见也必须拉取",
                            "author": {"username": "devuser", "name": "本人"},
                            "position": {"new_path": "OrderService.java", "new_line": 96},
                            "created_at": "2026-12-12T06:00:30Z",
                        },
                    ],
                }
            ]
        return {}

    monkeypatch.setattr("mt_pipeline.mr_watch._run_glab_api", fake_glab)
    resolved_out: set[int] = set()
    mrs, comments = fetch_mr_review_comments(
        "root/trade_cloud",
        [{"iid": 88, "target": "dev", "web_url": "https://gl/mr/88", "state": "opened"}],
        self_username="devuser",
        seen_note_ids=[],
        resolved_note_ids_out=resolved_out,
    )
    assert len(mrs) == 1 and mrs[0]["state"] == "opened"
    assert [c["note_id"] for c in comments] == [10, 12, 11]
    assert 3 in resolved_out
    formatted = format_mr_comments_for_fix(comments)
    assert "共聚合 3 条" in formatted
    assert "OrderService.java:42" in formatted and "OrderService.java:96" in formatted

    # 静默防抖：最新评论 06:01:00Z，当前 06:02:00Z (<180s) -> 等待；06:05:00Z (>=180s) -> 放行
    in_q, rem = is_within_quiet_window(
        comments, 180, now=datetime(2026, 12, 12, 6, 2, 0, tzinfo=timezone.utc)
    )
    assert in_q is True and rem == 120
    in_q2, rem2 = is_within_quiet_window(
        comments, 180, now=datetime(2026, 12, 12, 6, 5, 0, tzinfo=timezone.utc)
    )
    assert in_q2 is False and rem2 == 0

    # 熔断：retries 上限 / escalateAfter 超时（仅 auto_fix=True 全自动模式生效） / 总预算超限
    cfg = AppConfig(
        mr_watch=MrWatchConfig(auto_fix=False, max_retries=2, escalate_after_min=60),
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=5.0),
    )
    esc1, r1 = evaluate_mr_watch_escalation(cfg, {"total_cost_usd": 1.0}, {"fix_rounds": 2})
    assert esc1 is True and "最大轮次上限" in r1

    old_start = (datetime.now(timezone.utc) - timedelta(minutes=75)).isoformat()
    esc2_semi, _ = evaluate_mr_watch_escalation(
        cfg, {"total_cost_usd": 1.0}, {"fix_rounds": 1, "first_triggered_at": old_start}
    )
    assert esc2_semi is False

    cfg_auto = AppConfig(
        mr_watch=MrWatchConfig(auto_fix=True, max_retries=2, escalate_after_min=60),
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=5.0),
    )
    esc2, r2 = evaluate_mr_watch_escalation(
        cfg_auto, {"total_cost_usd": 1.0}, {"fix_rounds": 1, "first_triggered_at": old_start}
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


def test_chat_plan_image_attachment_upload_preview_and_prompt(tmp_path: Path) -> None:
    import base64

    repo_dir = tmp_path / "repo_img"
    _init_git_repo(repo_dir)
    cfg = _make_test_config(tmp_path, repo_dir)
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-8899",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "图片贴图测试",
            "manual_desc": "验证聊天框图片上传",
            "auto_start": False,
        },
    )
    tid = resp.json()["task"]["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)

    # 1. 非图片 MIME 拦截
    bad = client.post(
        f"/api/tasks/{tid}/attachments",
        json={"filename": "a.txt", "data_url": "data:text/plain;base64,aGVsbG8="},
    )
    assert bad.status_code == 400

    # 2. 上传最小合法 PNG，验证读取与路径穿越防护
    png_bytes = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )
    data_url = "data:image/png;base64," + base64.b64encode(png_bytes).decode("ascii")
    up = client.post(
        f"/api/tasks/{tid}/attachments",
        json={"filename": "demo.png", "data_url": data_url},
    )
    assert up.status_code == 200
    info = up.json()
    assert info["filename"].endswith(".png")
    assert Path(info["path"]).is_file()

    got = client.get(info["url"])
    assert got.status_code == 200
    assert got.content == png_bytes

    trav = client.get(f"/api/tasks/{tid}/attachments/..secret.png")
    assert trav.status_code == 400

    # 3. 仅发图片（不打字）也能触发 chat-plan，且消息包含预览链接与本地路径
    chat_r = client.post(
        f"/api/tasks/{tid}/chat-plan",
        json={"message": "", "images": [info["filename"]], "fresh_session": False},
    )
    assert chat_r.status_code == 200
    assert chat_r.json()["images"] == [info["filename"]]
    ctx.runner.wait_for_idle(tid, timeout=10)

    msgs = ctx.db.list_messages(tid, stage="analyze")
    user_msgs = [m for m in msgs if m["role"] == "user"]
    assert user_msgs
    last_u = user_msgs[-1]["content"]
    assert info["url"] in last_u
    assert info["path"] in last_u
    assert "Read 工具" in last_u


def test_all_reply_endpoints_support_image_attachments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """验证除方案续聊外，审查决策、人工自测、批准方案、重跑、MR批量修复与产品回复吸收接口均支持附带图片。"""
    import base64

    repo_dir = tmp_path / "repo_all_img"
    _init_git_repo(repo_dir)
    cfg = _make_test_config(tmp_path, repo_dir)
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-9001",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "全回复框图片透传测试",
            "manual_desc": "验证各阶段回复接口都能合并图片与本地路径",
            "auto_start": False,
        },
    )
    tid = resp.json()["task"]["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)

    png_bytes = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )
    data_url = "data:image/png;base64," + base64.b64encode(png_bytes).decode("ascii")
    up = client.post(
        f"/api/tasks/{tid}/attachments",
        json={"filename": "shot.png", "data_url": data_url},
    )
    assert up.status_code == 200
    img = up.json()
    fname, fpath, furl = img["filename"], img["path"], img["url"]

    captured: Dict[str, Any] = {}

    # 1. /review-decision
    ctx.db.update_task(tid, status="WAIT_REVIEW_DECISION")
    monkeypatch.setattr(
        ctx.runner,
        "handle_review_decision",
        lambda task_id, **kw: captured.update({"review_decision": kw}),
    )
    r_rev = client.post(
        f"/api/tasks/{tid}/review-decision",
        json={"decision": "fix", "note": "请按截图调整 SQL 权限", "images": [fname], "fresh_session": True},
    )
    assert r_rev.status_code == 200
    assert r_rev.json()["images"] == [fname]
    assert fpath in captured["review_decision"]["note"]
    assert furl in captured["review_decision"]["note"]
    assert "Read 工具" in captured["review_decision"]["note"]

    # 2. /confirm-selftest（空文本+空图拦截；仅图放行）
    ctx.db.update_task(tid, status="WAIT_MANUAL_SELFTEST")
    r_self_empty = client.post(
        f"/api/tasks/{tid}/confirm-selftest",
        json={"evidence_note": "", "images": [], "passed": True},
    )
    assert r_self_empty.status_code == 400

    monkeypatch.setattr(
        ctx.runner,
        "confirm_manual_selftest",
        lambda task_id, **kw: captured.update({"confirm_selftest": kw}),
    )
    r_self = client.post(
        f"/api/tasks/{tid}/confirm-selftest",
        json={"evidence_note": "", "images": [fname], "passed": False, "fresh_session": True},
    )
    assert r_self.status_code == 200
    assert r_self.json()["images"] == [fname]
    assert fpath in captured["confirm_selftest"]["evidence_note"]
    assert "Read 工具" in captured["confirm_selftest"]["evidence_note"]

    # 3. /approve-plan
    ctx.db.update_task(tid, status="WAIT_PLAN_APPROVAL")
    monkeypatch.setattr(
        ctx.runner,
        "approve_plan_and_continue",
        lambda task_id, **kw: captured.update({"approve_plan": kw}),
    )
    r_app = client.post(
        f"/api/tasks/{tid}/approve-plan",
        json={"extra_instructions": "按钮样式对齐截图", "images": [fname]},
    )
    assert r_app.status_code == 200
    assert r_app.json()["images"] == [fname]
    assert fpath in captured["approve_plan"]["extra_instructions"]

    # 4. /retry
    monkeypatch.setattr(
        ctx.runner,
        "retry_from_stage",
        lambda task_id, **kw: captured.update({"retry": kw}),
    )
    r_retry = client.post(
        f"/api/tasks/{tid}/retry",
        json={"stage": "implement", "feedback": "", "images": [fname], "resume_session": True},
    )
    assert r_retry.status_code == 200
    assert r_retry.json()["images"] == [fname]
    assert fpath in captured["retry"]["feedback"]

    # 5. /mr-watch/fix
    monkeypatch.setattr(
        ctx.mr_poller,
        "trigger_batch_fix",
        lambda task_id, **kw: (captured.update({"mr_watch_fix": kw}) or {"ok": True, "consumed_count": 1, "fix_rounds": 1}),
    )
    r_mw = client.post(
        f"/api/tasks/{tid}/mr-watch/fix",
        json={"note_ids": [101], "extra_note": "看截图说明", "images": [fname]},
    )
    assert r_mw.status_code == 200
    assert r_mw.json()["images"] == [fname]
    assert fpath in captured["mr_watch_fix"]["extra_note"]

    # 6. /product-qa/absorb
    inq = ctx.db.create_inquiry(
        task_id=tid,
        channel="dm",
        product_name="产品A",
        product_user_id="u1",
    )
    ctx.db.update_inquiry(
        inq["id"],
        status="SENT_WAITING",
        pending_replies=[{"id": "m1", "sender": "产品A", "time": "2026-12-14 11:00", "content": "确认第1条"}],
    )
    monkeypatch.setattr(
        ctx.runner,
        "chat_plan",
        lambda task_id, **kw: captured.update({"pqa_absorb": kw}),
    )
    r_pqa = client.post(
        f"/api/tasks/{tid}/product-qa/absorb",
        json={"extra_note": "结合原型图", "images": [fname]},
    )
    assert r_pqa.status_code == 200
    assert r_pqa.json()["images"] == [fname]
    assert fpath in captured["pqa_absorb"]["message"]


def test_plan_chat_session_round_resets_on_fresh_session(tmp_path: Path) -> None:
    """验证方案续聊按真实 session_id 统计「第几次会话 · 第几轮」，新开会话后立刻清零腐化提示。"""
    repo_dir = tmp_path / "repo_sess"
    _init_git_repo(repo_dir)
    cfg = _make_test_config(
        tmp_path,
        repo_dir,
        pipeline=PipelineBehaviorConfig(plan_chat_fresh_hint_rounds=2),
    )
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-9002",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "会话轮次计数测试",
            "manual_desc": "验证新开会话重置腐化提示",
            "auto_start": False,
        },
    )
    tid = resp.json()["task"]["id"]

    # 第 1 次会话 · 第 1 轮（初始分析）
    ctx.runner.start_to_plan_gate(tid, sync=True)
    d1 = client.get(f"/api/tasks/{tid}").json()
    s1 = d1["plan_chat_session"]
    assert s1["session_index"] == 1
    assert s1["session_round"] == 1
    assert s1["session_resume_rounds"] == 0
    assert d1["plan_chat_fresh_hint"] is False

    # 第 1 次会话续聊 2 次（达到阈值 2 → 触发腐化提示）
    ctx.runner.chat_plan(tid, message="第1次补充", fresh_session=False, sync=True)
    ctx.runner.chat_plan(tid, message="第2次补充", fresh_session=False, sync=True)
    d2 = client.get(f"/api/tasks/{tid}").json()
    s2 = d2["plan_chat_session"]
    assert s2["session_index"] == 1
    assert s2["session_round"] == 3
    assert s2["session_resume_rounds"] == 2
    assert d2["plan_chat_fresh_hint"] is True

    # 点「新会话重分析」→ 第 2 次会话 · 第 1 轮（腐化提示立刻清除！）
    ctx.runner.chat_plan(tid, message="新会话重算", fresh_session=True, sync=True)
    d3 = client.get(f"/api/tasks/{tid}").json()
    s3 = d3["plan_chat_session"]
    assert s3["session_index"] == 2
    assert s3["session_round"] == 1
    assert s3["session_resume_rounds"] == 0
    assert s3["total_rounds"] == 4
    assert d3["plan_chat_fresh_hint"] is False

    # 第 2 次会话再续聊 1 次 → 第 2 次会话 · 第 2 轮（仍低于阈值 2）
    ctx.runner.chat_plan(tid, message="新会话第1次续聊", fresh_session=False, sync=True)
    d4 = client.get(f"/api/tasks/{tid}").json()
    s4 = d4["plan_chat_session"]
    assert s4["session_index"] == 2
    assert s4["session_round"] == 2
    assert s4["session_resume_rounds"] == 1
    assert s4["total_rounds"] == 5
    assert d4["plan_chat_fresh_hint"] is False


def test_evidence_gallery_and_adb_live_screen_guards(tmp_path: Path) -> None:
    repo = tmp_path / "repo_ev"
    _init_git_repo(repo)
    cfg = _make_test_config(tmp_path, repo)
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-99102",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "PDA 实景监控测试",
            "manual_desc": "验证子目录证据图与 ADB 看屏参数校验",
            "auto_start": False,
        },
    )
    assert resp.status_code == 200
    tid = resp.json()["task"]["id"]
    ws_dir = Path(ctx.config.paths.agent_workspace_root) / "tasks" / "99102-pda-visual"
    ctx.db.update_task(tid, workspace_dir=str(ws_dir))
    ev_dir = ws_dir / "evidence"
    (ev_dir / "dt50").mkdir(parents=True, exist_ok=True)
    png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 24
    (ev_dir / "dt50" / "order_en.png").write_bytes(png_bytes)
    (ev_dir / "pc_page.jpg").write_bytes(b"\xff\xd8\xff\xe0" + b"\x00" * 16)

    # 1. 列出子目录与根目录证据图
    r_list = client.get(f"/api/tasks/{tid}/evidence")
    assert r_list.status_code == 200
    items = r_list.json()["items"]
    rel_paths = [x["rel_path"] for x in items]
    assert "dt50/order_en.png" in rel_paths
    assert "pc_page.jpg" in rel_paths

    # 2. 按相对路径读取子目录截图 + 路径穿越拦截
    r_ok = client.get(f"/api/tasks/{tid}/evidence/file", params={"path": "dt50/order_en.png"})
    assert r_ok.status_code == 200 and r_ok.content.startswith(b"\x89PNG")
    r_bad = client.get(f"/api/tasks/{tid}/evidence/file", params={"path": "../../etc/passwd"})
    assert r_bad.status_code == 400

    # 3. ADB 截屏非法 serial 拦截
    r_bad_serial = client.get("/api/live/adb/screen", params={"serial": "abc;rm -rf /"})
    assert r_bad_serial.status_code == 400


def test_build_test_exception_and_fail_task_close_running_step_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo_zombie"
    _init_git_repo(repo)
    cfg = _make_test_config(tmp_path, repo)
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-99103",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "异常收口回归测试",
            "manual_desc": "验证 build_test 抛异常与 _fail_task 自动关闭 RUNNING 记录",
            "auto_start": False,
        },
    )
    assert resp.status_code == 200
    tid = resp.json()["task"]["id"]
    ws_dir = Path(ctx.config.paths.agent_workspace_root) / "tasks" / "99103-zombie"
    ws_dir.mkdir(parents=True, exist_ok=True)
    ctx.db.update_task(tid, repo_path=str(repo), workspace_dir=str(ws_dir))

    # 1. build_test 内部直接抛出 PermissionError 时，step_run 必须被收口为 FAILED
    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise PermissionError("[Errno 13] Permission denied: './gradlew'")

    monkeypatch.setattr("mt_pipeline.runner.run_build_and_test_gate", _boom)
    with pytest.raises(PermissionError):
        ctx.runner._stage_build_test_with_autofix(tid)

    runs_after_boom = ctx.db.list_step_runs(tid)
    assert len(runs_after_boom) == 1
    assert runs_after_boom[0]["status"] == "FAILED"
    assert "Permission denied" in (runs_after_boom[0]["summary"] or "")

    # 2. _fail_task 兜底关闭任意阶段残留的 RUNNING step_run
    orphan_run_id = ctx.db.create_step_run(
        task_id=tid, stage="deliver", engine="mr-create.sh"
    )
    ctx.runner._fail_task(tid, "deliver", "MR 标题为空，请先补全 MR 草稿")
    runs_after_fail = {r["id"]: r for r in ctx.db.list_step_runs(tid)}
    assert runs_after_fail[orphan_run_id]["status"] == "FAILED"
    assert "MR 标题为空" in (runs_after_fail[orphan_run_id]["summary"] or "")
    assert ctx.db.get_task(tid)["status"] == "FAILED"


def test_stale_running_step_run_does_not_pollute_or_overwrite_waiting_task(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo_reset"
    _init_git_repo(repo)
    cfg = _make_test_config(tmp_path, repo)
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-99104",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "失联横幅与复位保护测试",
            "manual_desc": "验证等待态不被历史 RUNNING 污染且 /stop 不覆盖等待态",
            "auto_start": False,
        },
    )
    assert resp.status_code == 200
    tid = resp.json()["task"]["id"]
    ws_dir = Path(ctx.config.paths.agent_workspace_root) / "tasks" / "99104-reset"
    ws_dir.mkdir(parents=True, exist_ok=True)
    ctx.db.update_task(
        tid,
        repo_path=str(repo),
        workspace_dir=str(ws_dir),
        status="WAIT_REVIEW_DECISION",
        current_stage="review",
    )

    # 模拟更早阶段遗留了一条 RUNNING step_run
    stale_id = ctx.db.create_step_run(
        task_id=tid, stage="build_test", engine="build-queue.sh"
    )

    # 等待态下详情接口不应再渲染失联 live_progress
    detail = client.get(f"/api/tasks/{tid}").json()
    assert detail["live_progress"] is None

    # 即使显式调用 /stop，也只清理残留 step_run，不把 WAIT_REVIEW_DECISION 覆盖成 FAILED
    r_stop = client.post(f"/api/tasks/{tid}/stop")
    assert r_stop.status_code == 200
    assert r_stop.json()["mode"] == "reset"
    assert ctx.db.get_task(tid)["status"] == "WAIT_REVIEW_DECISION"
    runs = {r["id"]: r for r in ctx.db.list_step_runs(tid)}
    assert runs[stale_id]["status"] == "FAILED"

    # 若任务本身处于运行中状态且失联，则详情仍应暴露 live_progress(is_alive=False)，且 /stop 正常复位为 FAILED
    ctx.db.update_task(tid, status="BUILDING_TESTING", current_stage="build_test")
    stuck_id = ctx.db.create_step_run(
        task_id=tid, stage="build_test", engine="build-queue.sh"
    )
    detail_stuck = client.get(f"/api/tasks/{tid}").json()
    assert detail_stuck["live_progress"] is not None
    assert detail_stuck["live_progress"]["run_id"] == stuck_id
    assert detail_stuck["live_progress"]["is_alive"] is False

    r_stop2 = client.post(f"/api/tasks/{tid}/stop")
    assert r_stop2.status_code == 200
    assert ctx.db.get_task(tid)["status"] == "FAILED"
    runs2 = {r["id"]: r for r in ctx.db.list_step_runs(tid)}
    assert runs2[stuck_id]["status"] == "FAILED"


def test_chat_uploads_isolated_from_selftest_evidence_and_green_badge_prompt(
    tmp_path: Path,
) -> None:
    """验证聊天/钉钉贴图不会混入『最新证据图』与交付证明，同时兼容历史贴图回读，且自测提示词强制绿框+左上角标。"""
    import base64
    from mt_pipeline.prompts import build_selftest_prompt

    repo_dir = tmp_path / "repo_ev"
    _init_git_repo(repo_dir)
    cfg = _make_test_config(tmp_path, repo_dir)
    app = create_app(cfg)
    ctx = app.state.ctx
    client = TestClient(app)

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-18972",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "测试聊天贴图与自测证据隔离",
            "manual_desc": "配货包装页面改动",
            "auto_start": False,
        },
    )
    tid = resp.json()["task"]["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)

    task_row = ctx.db.get_task(tid)
    assert task_row is not None
    ws = TaskWorkspace(ctx.config.paths.agent_workspace_root, task_row["workspace_dir"])

    png_bytes = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )
    data_url = "data:image/png;base64," + base64.b64encode(png_bytes).decode("ascii")

    # 1. 新上传聊天图片应写入 evidence/.chat/，看图接口 200，但 /evidence 列表必须为空
    up = client.post(
        f"/api/tasks/{tid}/attachments",
        json={"filename": "chat_q.png", "data_url": data_url},
    )
    assert up.status_code == 200
    up_info = up.json()
    assert "/.chat/" in up_info["path"]
    assert client.get(up_info["url"]).status_code == 200

    # 2. 模拟历史存量直接落在 evidence/ 根目录下的 chat-*.png 与 dingtalk-*.png
    legacy_chat = ws.evidence_dir / "chat-20261215-170614-1df8d2.png"
    legacy_dt = ws.evidence_dir / "dingtalk-20261215-170700-abcdef.png"
    legacy_chat.write_bytes(png_bytes)
    legacy_dt.write_bytes(png_bytes)

    # 历史贴图通过 /attachments 仍可正常回读（旧聊天气泡不断链），但绝不出现在 /evidence 列表里
    assert (
        client.get(f"/api/tasks/{tid}/attachments/{legacy_chat.name}").status_code
        == 200
    )
    ev_empty = client.get(f"/api/tasks/{tid}/evidence").json()["items"]
    assert ev_empty == []
    assert ws.snapshot_artifacts()["evidence_files"] == []

    # 3. 写入真正的自测截图（含子目录）后，/evidence 只返回真实自测证据图
    real_web = ws.evidence_dir / "selftest-01-pack-page.jpg"
    real_pda_dir = ws.evidence_dir / "dt50"
    real_pda_dir.mkdir(parents=True, exist_ok=True)
    real_pda = real_pda_dir / "pack-confirm.jpg"
    real_web.write_bytes(png_bytes)
    real_pda.write_bytes(png_bytes)

    ev_items = client.get(f"/api/tasks/{tid}/evidence").json()["items"]
    ev_names = {it["rel_path"] for it in ev_items}
    assert ev_names == {"selftest-01-pack-page.jpg", "dt50/pack-confirm.jpg"}

    # 4. 校验 build_selftest_prompt 内置了强制改动页截图 + #16a34a 绿框 + 左上角绿底白字『✓ 本次改动』角标规范
    st_prompt = build_selftest_prompt(
        config=ctx.config,
        task=task_row,
        workspace=ws,
        repo_path=Path(task_row["repo_path"]),
    )
    assert "#16a34a" in st_prompt
    assert "✓ 本次改动" in st_prompt
    assert "__mt_hl" in st_prompt
    assert "selftest-01-main.jpg" in st_prompt
