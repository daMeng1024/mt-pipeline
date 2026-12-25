"""测试数据并行准备（阶段 A 预造 + 阶段 B 编码差异增量补造 + 双红线硬门禁 + 软降级）单元测试。"""

from __future__ import annotations

import stat
import subprocess
import threading
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    NotificationsConfig,
    PathsConfig,
    PipelineBehaviorConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.engines import EngineResult
from mt_pipeline.models import TaskStatus
from mt_pipeline.prompts import (
    build_prep_selftest_data_prompt,
    build_selftest_prompt,
)
from mt_pipeline.selftest_data_prep import (
    STAGE_PREP_TEST_DATA,
    SelftestDataPrepManager,
    extract_test_data_delta,
    resolve_external_api_policy,
)
from mt_pipeline.trace import prompt_file_path
from mt_pipeline.workspace import TaskWorkspace


def _init_temp_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "-C", str(path), "init", "-b", "master"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(path), "config", "user.email", "test@local"], check=True
    )
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(
        ["git", "-C", str(path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )


def _create_fake_mr_script(path: Path) -> None:
    path.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        'echo "首次提 MR: 是"\n',
        encoding="utf-8",
    )
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def _build_mock_app(tmp_path: Path) -> tuple[TestClient, Any]:
    repo = tmp_path / "repo_mock"
    _init_temp_git_repo(repo)
    ws_root = tmp_path / "agent-workspace"
    fake_mr = tmp_path / "fake-mr.sh"
    _create_fake_mr_script(fake_mr)

    mock_stages = {
        k: StageEngineConfig(
            engine="mock", readonly=(k in ("clarify", "analyze", "review", "draft_mr"))
        )
        for k in ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
    }
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(ws_root),
            mr_create_script=str(fake_mr),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        pipeline=PipelineBehaviorConfig(
            parallel_prep_test_data=True,
            prep_test_data_join_timeout_sec=30,
            prep_test_data_build_delay_sec=0.0,
        ),
        engines=mock_stages,
        repo_pool=[
            RepoPoolEntry(name="slot_1", project="trade_cloud", path=str(repo))
        ],
    )
    app = create_app(cfg)
    return TestClient(app), app.state.ctx


def test_delta_parser_and_external_api_dual_guard(tmp_path: Path) -> None:
    # 1) TEST_DATA_DELTA 解析：无标记 / NONE / 中文无变化均返回空字符串（0 额度跳过）
    assert extract_test_data_delta("# 报告\n无特殊说明") == ""
    assert extract_test_data_delta("TEST_DATA_DELTA: NONE") == ""
    assert extract_test_data_delta("- `TEST_DATA_DELTA`: None（未改动前置数据条件）") == ""
    assert extract_test_data_delta("**TEST_DATA_DELTA**：无变化。") == ""

    # 多轮追加时以最后一条为准
    multi = (
        "TEST_DATA_DELTA: NONE\n"
        "## 回炉更新\n"
        "- TEST_DATA_DELTA: 新增调拨少货状态=3 的待包装调拨单；\n"
    )
    assert extract_test_data_delta(multi) == "新增调拨少货状态=3 的待包装调拨单"

    # 2) 外部三方 API 显式授权策略：开关 + 非空白名单必须同时满足
    assert resolve_external_api_policy({}).allowed is False
    assert (
        resolve_external_api_policy(
            {"extra_context": {"allow_external_api": True, "external_api_whitelist": "  "}}
        ).allowed
        is False
    )
    pol_ok = resolve_external_api_policy(
        {
            "extra_context": {
                "allow_external_api": True,
                "external_api_whitelist": "喜运达沙箱预下单接口",
            }
        }
    )
    assert pol_ok.allowed is True
    assert pol_ok.whitelist == "喜运达沙箱预下单接口"

    # 3) 提示词红线注入校验
    ws = TaskWorkspace.ensure(
        tmp_path / "ws",
        zentao_id="19001",
        title="配货包装校验",
        project="trade_cloud",
    )
    ws.write_text(ws.plan_path, "# 方案\n- 自测：扫单号包装\n")
    cfg = AppConfig()
    task_default = {
        "id": 1,
        "zentao_id": "19001",
        "item_type": "task",
        "title": "配货包装校验",
        "project": "trade_cloud",
        "branch_name": "feature/dev/task-19001",
        "extra_context": {},
    }
    p_default = build_prep_selftest_data_prompt(
        config=cfg, task=task_default, workspace=ws, repo_path=tmp_path / "repo"
    )
    assert "只能通过正常业务流程造出新数据（数据库严格只读）" in p_default
    assert "严禁执行 `INSERT` / `UPDATE` / `DELETE` / `DDL`" in p_default
    assert "未显式授权" in p_default

    task_whitelisted = {
        **task_default,
        "extra_context": {
            "allow_external_api": True,
            "external_api_whitelist": "Shopee 沙箱获取面单参数接口",
        },
    }
    ws.write_text(ws.selftest_data_path, "- 预造单号：`RKD-NEW-001`\n")
    p_self = build_selftest_prompt(
        config=cfg, task=task_whitelisted, workspace=ws, repo_path=tmp_path / "repo"
    )
    assert "Shopee 沙箱获取面单参数接口" in p_self
    assert "RKD-NEW-001" in p_self


def test_parallel_prep_phase_a_only_when_no_delta_and_doc_endpoint(
    tmp_path: Path,
) -> None:
    client, ctx = _build_mock_app(tmp_path)
    runner = ctx.runner

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19101",
            "project": "trade_cloud",
            "selftest_mode": "auto_local",
            "skip_zentao_fetch": True,
            "manual_title": "并行预造数据无方案差异闭环",
            "manual_desc": "验证阶段A预造 + DELTA=NONE 时不触发阶段B + 自测自动注入清单",
            "auto_start": True,
        },
    )
    assert resp.status_code == 200
    tid = resp.json()["task"]["id"]
    runner.wait_for_idle(tid, timeout=10)

    # 勾选外部 API 但不填白名单 -> 400 硬拦截
    bad = client.post(
        f"/api/tasks/{tid}/approve-plan",
        json={"allow_external_api": True, "external_api_whitelist": "   "},
    )
    assert bad.status_code == 400

    # 正常默认批准（严禁外部 API）
    ok = client.post(
        f"/api/tasks/{tid}/approve-plan",
        json={"extra_instructions": "按最小改动实现"},
    )
    assert ok.status_code == 200
    runner.wait_for_idle(tid, timeout=15)

    detail = client.get(f"/api/tasks/{tid}").json()
    assert detail["task"]["status"] == TaskStatus.WAIT_MR_APPROVAL.value
    assert "MOCK-BIZ-19101-01" in detail["artifacts"]["selftest_data_md"]
    assert "[阶段 B 按编码差异更新]" not in detail["artifacts"]["selftest_data_md"]

    # prep_test_data 仅执行了 1 轮（DELTA=NONE 零额外调用）
    prep_runs = [
        r for r in detail["step_runs"] if r["stage"] == STAGE_PREP_TEST_DATA
    ]
    assert len(prep_runs) == 1
    assert prep_runs[0]["status"] == "SUCCESS"

    # 验证 selftest 真实提示词中已注入预造数据清单
    self_runs = [r for r in detail["step_runs"] if r["stage"] == "selftest"]
    assert len(self_runs) == 1
    self_prompt_text = prompt_file_path(Path(self_runs[0]["log_path"])).read_text(
        encoding="utf-8"
    )
    assert "MOCK-BIZ-19101-01" in self_prompt_text

    # 验证独立全屏阅读页支持 selftest_data
    doc_resp = client.get(f"/api/tasks/{tid}/docs/selftest_data?raw=1")
    assert doc_resp.status_code == 200
    assert "MOCK-BIZ-19101-01" in doc_resp.text


def test_parallel_prep_phase_b_delta_resume_on_plan_change_in_implement(
    tmp_path: Path,
) -> None:
    client, ctx = _build_mock_app(tmp_path)
    runner = ctx.runner

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19102",
            "project": "trade_cloud",
            "selftest_mode": "manual_local",
            "skip_zentao_fetch": True,
            "manual_title": "编码期调整方案触发阶段B增量补造",
            "manual_desc": "验证 manual_local 同样预造 + TEST_DATA_DELTA 触发续聊增量补造",
            "auto_start": True,
        },
    )
    tid = resp.json()["task"]["id"]
    runner.wait_for_idle(tid, timeout=10)

    # 通过 MOCK_FORCE_DATA_DELTA 让 mock implement 输出非空 TEST_DATA_DELTA，并测试显式外部 API 白名单
    ok = client.post(
        f"/api/tasks/{tid}/approve-plan",
        json={
            "extra_instructions": "MOCK_FORCE_DATA_DELTA: 新增采购少货自动生成盘点亏损出库单样本",
            "allow_external_api": True,
            "external_api_whitelist": "测试沙箱物流查询接口",
        },
    )
    assert ok.status_code == 200
    runner.wait_for_idle(tid, timeout=15)

    detail = client.get(f"/api/tasks/{tid}").json()
    assert detail["task"]["status"] == TaskStatus.WAIT_MANUAL_SELFTEST.value

    data_md = detail["artifacts"]["selftest_data_md"]
    assert "MOCK-BIZ-19102-01" in data_md
    assert "[阶段 B 按编码差异更新]" in data_md
    assert "MOCK-DELTA-19102-02" in data_md
    assert "测试沙箱物流查询接口" in data_md

    # 阶段 A + 阶段 B 共 2 次运行，且阶段 B 复用了阶段 A 的 session_id
    prep_runs = [
        r for r in detail["step_runs"] if r["stage"] == STAGE_PREP_TEST_DATA
    ]
    assert len(prep_runs) == 2
    assert prep_runs[0]["status"] == "SUCCESS"
    assert prep_runs[1]["status"] == "SUCCESS"
    assert prep_runs[0]["session_id"] == prep_runs[1]["session_id"]


def test_unit_only_mode_skips_data_prep_zero_quota(tmp_path: Path) -> None:
    client, ctx = _build_mock_app(tmp_path)
    runner = ctx.runner

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19103",
            "project": "trade_cloud",
            "selftest_mode": "unit_only",
            "skip_zentao_fetch": True,
            "manual_title": "纯单测模式不启动造数线程",
            "manual_desc": "unit_only 应完全跳过 prep_test_data",
            "auto_start": True,
        },
    )
    tid = resp.json()["task"]["id"]
    runner.wait_for_idle(tid, timeout=10)

    client.post(f"/api/tasks/{tid}/approve-plan", json={})
    runner.wait_for_idle(tid, timeout=15)

    detail = client.get(f"/api/tasks/{tid}").json()
    assert detail["task"]["status"] == TaskStatus.WAIT_MR_APPROVAL.value
    prep_runs = [
        r for r in detail["step_runs"] if r["stage"] == STAGE_PREP_TEST_DATA
    ]
    assert prep_runs == []
    assert detail["artifacts"]["selftest_data_md"] == ""


def test_join_timeout_soft_fail_never_blocks_main_pipeline(tmp_path: Path) -> None:
    _, ctx = _build_mock_app(tmp_path)
    db = ctx.db
    ws = TaskWorkspace.ensure(
        tmp_path / "agent-workspace",
        zentao_id="19104",
        title="造数超时软降级测试",
        project="trade_cloud",
    )
    ws.write_text(ws.plan_path, "# 方案\n- 验证软降级\n")
    created = db.create_task(
        zentao_id="19104",
        item_type="task",
        zentao_url="",
        title="造数超时软降级测试",
        project="trade_cloud",
        selftest_mode="auto_local",
        repo_slot="slot_1",
        branch_name="feature/dev/task-19104",
    )
    tid = int(created["id"])
    db.update_task(
        tid,
        repo_path=str(tmp_path / "repo_mock"),
        workspace_dir=str(ws.dir),
    )

    started_ev = threading.Event()
    cancelled_seen = threading.Event()
    now_box = [100.0]

    def _fake_clock() -> float:
        # 第一次读取后立即推进超过 join_timeout_sec=0，零真实等待触发超时截断
        val = now_box[0]
        now_box[0] += 10.0
        return val

    def _blocking_execute_ai_step(
        *,
        task_id: int,
        stage: str,
        cancel_event_override: Optional[threading.Event] = None,
        **kwargs: Any,
    ) -> tuple[int, EngineResult]:
        run_id = db.create_step_run(task_id=task_id, stage=stage, engine="mock")
        started_ev.set()
        assert cancel_event_override is not None
        if cancel_event_override.wait(timeout=5.0):
            cancelled_seen.set()
        return run_id, EngineResult(
            exit_code=130,
            output_text="",
            command_display="mock-prep",
            log_path="",
            cancelled=True,
        )

    cfg = ctx.config.model_copy(deep=True)
    cfg.pipeline.prep_test_data_join_timeout_sec = 1
    mgr = SelftestDataPrepManager(
        config=cfg,
        db=db,
        load_workspace=lambda t: ws,
        resolve_stage_engine=lambda t, s: StageEngineConfig(engine="mock", readonly=False),
        resolve_reusable_session_id=lambda tid, st, eng, sid: None,
        clear_stage_session=lambda tid, st: None,
        execute_ai_step=_blocking_execute_ai_step,
        clock=_fake_clock,
    )

    assert mgr.start_on_implement(tid) is True
    assert started_ev.wait(timeout=5.0) is True

    # join_before_selftest 应触发超时软降级、通知后台取消且不抛异常
    mgr.join_before_selftest(tid)
    assert cancelled_seen.wait(timeout=5.0) is True
    events = [e["event_type"] for e in db.list_events(tid)]
    assert "PREP_DATA_TIMEOUT_FALLBACK" in events


def test_dingtalk_approve_external_api_guard_and_view_data_doc(tmp_path: Path) -> None:
    from mt_pipeline.dingtalk_bot import DingTalkControlPoller

    client, ctx = _build_mock_app(tmp_path)
    runner = ctx.runner
    poller = DingTalkControlPoller(
        ctx.config, ctx.db, runner, ctx.notifier, ctx.repo_pool, ctx.mr_poller
    )

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19105",
            "project": "trade_cloud",
            "selftest_mode": "manual_local",
            "skip_zentao_fetch": True,
            "manual_title": "钉钉批准外部API显式授权与看测试数据",
            "manual_desc": "验证钉钉普通批准默认关闭外部API，显式参数才开启",
            "auto_start": True,
        },
    )
    tid = resp.json()["task"]["id"]
    runner.wait_for_idle(tid, timeout=10)

    # 1) 钉钉显式附带 允许外部API=... 批准
    reply = poller.handle_command(text="#19105 批准 允许外部API=元仓测试沙箱查询")
    assert "方案已批准" in reply
    runner.wait_for_idle(tid, timeout=15)

    task_after = ctx.db.get_task(tid)
    assert task_after is not None
    pol = resolve_external_api_policy(task_after)
    assert pol.allowed is True
    assert pol.whitelist == "元仓测试沙箱查询"

    # 2) 钉钉「看测试数据」指令可读取预造的 selftest-data.md
    view_reply = poller.handle_command(text="#19105 看测试数据")
    assert "MOCK-BIZ-19105-01" in view_reply

    # 3) 若任务回到闸门 A 后发普通「批准」，必须强制清零旧的外部 API 授权不残留
    ctx.db.update_task(tid, status=TaskStatus.WAIT_PLAN_APPROVAL.value)
    poller.handle_command(text="#19105 批准 unit_only")
    runner.wait_for_idle(tid, timeout=15)
    task_reset = ctx.db.get_task(tid)
    assert resolve_external_api_policy(task_reset).allowed is False


def test_plan_with_external_api_mark_needs_explicit_answer(tmp_path: Path, monkeypatch) -> None:
    """方案标注了外部 API 时，页面和钉钉都必须明确授权或拒绝；重跑自测可以补授权。"""
    from mt_pipeline.dingtalk_bot import DingTalkControlPoller
    from mt_pipeline.workspace import TaskWorkspace

    client, ctx = _build_mock_app(tmp_path)
    poller = DingTalkControlPoller(ctx.config, ctx.db, ctx.runner, ctx.notifier, ctx.repo_pool, ctx.mr_poller)
    ws = TaskWorkspace(tmp_path / "agent-workspace", tmp_path / "agent-workspace" / "tasks" / "19106-ext")
    ws.write_text(ws.plan_path, "# 方案\n⚠️ 涉及外部 API：Winit 出库单查询\n")
    tid = ctx.db.create_task(
        zentao_id="19106", item_type="task", zentao_url="", title="外部接口", project="trade_cloud",
        selftest_mode="auto_local",
    )["id"]
    approved, retried = [], []
    monkeypatch.setattr(ctx.runner, "approve_plan_and_continue", lambda task_id, **kw: approved.append(task_id))
    monkeypatch.setattr(ctx.runner, "retry_from_stage", lambda task_id, **kw: retried.append(kw["stage"]))
    url = f"/api/tasks/{tid}"

    def reset():
        ctx.db.update_task(tid, status=TaskStatus.WAIT_PLAN_APPROVAL.value, current_stage="analyze",
                           workspace_dir=str(ws.dir))
        approved.clear()

    def policy():
        return resolve_external_api_policy(ctx.db.get_task(tid))

    reset()
    blocked = client.post(f"{url}/approve-plan", json={"selftest_mode": "unit_only"})
    assert blocked.status_code == 409 and "Winit 出库单查询" in blocked.json()["detail"]
    assert not approved and ctx.db.get_task(tid)["selftest_mode"] == "auto_local", "被拦下时不能改动任务"
    assert client.post(f"{url}/approve-plan", json={"deny_external_api": True}).status_code == 200
    assert approved == [tid] and not policy().allowed
    reset()
    allowed = {"allow_external_api": True, "external_api_whitelist": "Winit 出库单查询"}
    assert client.post(f"{url}/approve-plan", json=allowed).status_code == 200
    assert approved == [tid] and policy().whitelist == "Winit 出库单查询"
    reset()
    # 提交时改过的方案以提交内容为准。
    assert client.post(f"{url}/approve-plan", json={"plan_content": "# 方案\n不调外部接口"}).status_code == 200

    ws.write_text(ws.plan_path, "# 方案\n⚠️ 涉及外部 API：Winit 出库单查询\n")
    reset()
    reply = poller.handle_command(text="#19106 批准")
    assert "尚未批准" in reply and "Winit 出库单查询" in reply and not approved
    assert "方案已批准" in poller.handle_command(text="#19106 批准 不调外部API")
    assert approved == [tid] and not policy().allowed
    reset()
    assert "方案已批准" in poller.handle_command(text="#19106 批准 允许外部API=Winit出库单查询")
    assert approved == [tid] and policy().whitelist == "Winit出库单查询"

    ctx.db.mutate_extra_context(tid, lambda extra: extra.update(allow_external_api=False, external_api_whitelist=""))
    ctx.db.update_task(tid, status=TaskStatus.WAIT_REVIEW_DECISION.value, current_stage="review")
    assert client.post(f"{url}/retry", json={"stage": "selftest"}).status_code == 200
    assert not policy().allowed
    again = client.post(f"{url}/retry", json={"stage": "selftest", "external_api_whitelist": "Winit 查询"})
    assert again.status_code == 200 and policy().whitelist == "Winit 查询" and retried == ["selftest"] * 2
    assert "EXTERNAL_API_AUTHORIZED" in [e["event_type"] for e in ctx.db.list_events(tid)]
    poller.stop()


def test_prep_engine_follows_selftest_unless_configured(tmp_path: Path) -> None:
    _, ctx = _build_mock_app(tmp_path)
    task = {"engine_overrides": {"selftest": {"engine": "codex"}}}
    ctx.config.engines["selftest"] = StageEngineConfig(engine="codex", timeout_sec=1800, max_tool_calls=180)
    cfg = ctx.runner.resolve_stage_engine(task, "prep_test_data")
    assert (cfg.engine, cfg.timeout_sec, cfg.max_tool_calls) == ("codex", 600, 45)
    ctx.config.engines["prep_test_data"] = StageEngineConfig(engine="claude", readonly=False)
    cfg = ctx.runner.resolve_stage_engine(task, "prep_test_data")
    assert cfg.engine == "claude" and not cfg.readonly
