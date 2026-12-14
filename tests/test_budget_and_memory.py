"""按任务按阶段预算调整、--resume 增量计费与防假熔断、防失忆决策记忆与对话气泡拆分测试。"""

from __future__ import annotations

import json
import stat
import subprocess
from pathlib import Path

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.engines import build_engine_command, run_engine
from mt_pipeline.prompts import (
    build_analyze_prompt,
    build_plan_chat_resume_prompt,
    split_chat_reply_and_plan,
)
from mt_pipeline.workspace import TaskWorkspace


def _init_temp_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@local"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)


def test_build_engine_command_resume_adds_prior_session_budget(tmp_path: Path) -> None:
    cfg = StageEngineConfig(engine="claude", readonly=True, max_budget_usd=1.5)
    c_new = build_engine_command(cfg, prompt="first", cwd=tmp_path)
    idx_new = c_new.cmd.index("--max-budget-usd")
    assert c_new.cmd[idx_new + 1] == "1.5"

    c_res = build_engine_command(
        cfg,
        prompt="second",
        cwd=tmp_path,
        resume_session_id="sid-abc",
        prior_session_cost_usd=2.8,
    )
    idx_res = c_res.cmd.index("--max-budget-usd")
    assert float(c_res.cmd[idx_res + 1]) == 4.3


def test_split_chat_reply_and_plan() -> None:
    raw = (
        "<!-- CHAT_REPLY_START -->\n"
        "1. 后端一起改已记入方案\n"
        "2. 切换按钮放在九宫格右上角\n"
        "<!-- CHAT_REPLY_END -->\n\n"
        "# 实施方案 v2\n\n## 1. 摘要\n具体内容"
    )
    reply, plan = split_chat_reply_and_plan(raw)
    assert "后端一起改已记入方案" in reply
    assert "CHAT_REPLY_START" not in plan
    assert plan.startswith("# 实施方案 v2")

    # 无标记时的兜底简明摘要
    reply2, plan2 = split_chat_reply_and_plan("# 方案\n- 核心改法 A\n- 核心改法 B")
    assert "核心改法 A" in reply2
    assert plan2.startswith("# 方案")


def test_anti_amnesia_prompts_preserve_history_and_prev_plan(tmp_path: Path) -> None:
    ws = TaskWorkspace.ensure(
        str(tmp_path / "ws"),
        zentao_id="18906",
        title="PDA 多语种",
        project="mobile-app",
        branch="feature/dev/task-18906",
    )
    ws.write_text(ws.zentao_md_path, "# 禅道原文\nPDA 支持英文")
    ws.write_text(ws.plan_path, "# 方案 v1\n## 已拍板决策\n1. 共 4 个页面，后端一起改")

    history = [
        {"stage": "analyze", "role": "user", "created_at": "09:30", "content": "包含子任务 18910，共 4 个页面"},
        {"stage": "analyze", "role": "user", "created_at": "09:31", "content": "包含子任务 18910，共 4 个页面"},  # 重复应去重
        {"stage": "analyze", "role": "assistant", "created_at": "09:35", "content": "已更新"},
        {"stage": "analyze", "role": "user", "created_at": "09:41", "content": "放九宫格右上角，兼容 DT40/DT50"},
    ]

    # 1. 新开会话 / 重跑 analyze（即使 feedback 为空）也要带上全部历史拍板与最新 plan.md
    p_fresh = build_analyze_prompt(
        config=AppConfig(),
        task={"item_type": "task", "zentao_id": "18906", "zentao_url": "https://zt/18906", "project": "mobile-app"},
        workspace=ws,
        repo_path=tmp_path,
        feedback="",
        history_messages=history,
    )
    assert p_fresh.count("包含子任务 18910，共 4 个页面") == 1
    assert "放九宫格右上角，兼容 DT40/DT50" in p_fresh
    assert "共 4 个页面，后端一起改" in p_fresh
    assert "ExitPlanMode" in p_fresh

    # 2. 原会话续聊也附带此前历史决策，且不重复本轮消息
    p_resume = build_plan_chat_resume_prompt(
        workspace=ws,
        user_message="放九宫格右上角，兼容 DT40/DT50",
        history_messages=history,
    )
    assert "包含子任务 18910，共 4 个页面" in p_resume
    assert p_resume.count("放九宫格右上角，兼容 DT40/DT50") == 1
    assert "CHAT_REPLY_START" in p_resume


def test_run_engine_incremental_cost_and_no_false_fuse_on_final_result(
    tmp_path: Path, monkeypatch
) -> None:
    """用本地假 claude 可执行文件验证：
    1. --resume 增量计费不会重复累加历史会话费用；
    2. 模型已经产出完整 final_text 时，即使本轮费用略超上限也不会反手判 FAILED 丢弃方案。
    """
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    cost_file = tmp_path / "fake-cost.txt"
    fake_claude = fake_bin / "claude"
    fake_claude.write_text(
        "#!/usr/bin/env python3\n"
        "import json, pathlib\n"
        f"cost = float(pathlib.Path({str(cost_file)!r}).read_text().strip())\n"
        "print(json.dumps({'type':'system','subtype':'init','session_id':'sid-real-1'}), flush=True)\n"
        "print(json.dumps({'type':'result','session_id':'sid-real-1','total_cost_usd':cost,'result':'<!-- CHAT_REPLY_START -->\\n已回答\\n<!-- CHAT_REPLY_END -->\\n# 完整方案'}), flush=True)\n",
        encoding="utf-8",
    )
    fake_claude.chmod(fake_claude.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{fake_bin}:{subprocess.os.environ.get('PATH', '')}")

    ws = TaskWorkspace.ensure(
        str(tmp_path / "ws"),
        zentao_id="18906",
        title="测试增量计费",
        project="mobile-app",
        branch="feature/dev/test",
    )
    eng_cfg = StageEngineConfig(engine="claude", readonly=True, max_budget_usd=1.5)

    # 第 2 轮续聊：历史水位 1.20，Claude 返回会话累计 2.30 -> 本轮增量 1.10 <= 1.50
    cost_file.write_text("2.30", encoding="utf-8")
    r1 = run_engine(
        eng_cfg,
        stage="analyze",
        prompt="turn 2",
        cwd=tmp_path,
        log_file=tmp_path / "r1.log",
        task={"zentao_id": "18906"},
        workspace=ws,
        resume_session_id="sid-real-1",
        prior_session_cost_usd=1.20,
    )
    assert r1.exit_code == 0
    assert abs(r1.cost_usd - 1.10) < 1e-6
    assert abs(r1.raw_session_cost_usd - 2.30) < 1e-6
    assert not r1.budget_exceeded

    # 第 3 轮续聊：历史水位 2.30，Claude 已正常产出完整方案且累计 4.10（本轮增量 1.80 > 1.50）-> 保留成果不判 FAILED
    cost_file.write_text("4.10", encoding="utf-8")
    r2 = run_engine(
        eng_cfg,
        stage="analyze",
        prompt="turn 3",
        cwd=tmp_path,
        log_file=tmp_path / "r2.log",
        task={"zentao_id": "18906"},
        workspace=ws,
        resume_session_id="sid-real-1",
        prior_session_cost_usd=2.30,
    )
    assert r2.exit_code == 0
    assert abs(r2.cost_usd - 1.80) < 1e-6
    assert "完整方案" in r2.output_text


def test_per_task_per_stage_budget_api_and_unlimited_zero(tmp_path: Path) -> None:
    repo = tmp_path / "repo_mock"
    _init_temp_git_repo(repo)
    mock_stages = {
        k: StageEngineConfig(
            engine="mock",
            readonly=(k in ("analyze", "review", "draft_mr")),
            max_budget_usd=1.5 if k == "analyze" else 3.0,
            max_tool_calls=60,
        )
        for k in ("analyze", "implement", "selftest", "review", "draft_mr")
    }
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        engines=mock_stages,
        repo_pool=[RepoPoolEntry(name="repo_mock", project="trade_cloud", path=str(repo))],
    )
    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-18906",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "预算按阶段定制测试",
            "manual_desc": "验证每个任务每个阶段独立限额",
            "auto_start": False,
        },
    )
    assert resp.status_code == 200
    tid = resp.json()["task"]["id"]

    # 1. 单独修改本任务的 analyze=5.0, implement=0(不限), 总预算=0(不限), analyze工具=120
    up = client.post(
        f"/api/tasks/{tid}/budget",
        json={
            "max_task_cost_usd": 0,
            "stage_budgets": {"analyze": 5.0, "implement": 0},
            "stage_tool_calls": {"analyze": 120},
        },
    )
    assert up.status_code == 200

    detail = client.get(f"/api/tasks/{tid}").json()
    b = detail["budget"]
    assert b["limit_usd"] == 0.0
    assert b["stage_budgets"]["analyze"]["limit_usd"] == 5.0
    assert b["stage_budgets"]["analyze"]["default_usd"] == 1.5
    assert b["stage_budgets"]["analyze"]["max_tool_calls"] == 120
    assert b["stage_budgets"]["analyze"]["overridden"] is True
    assert b["stage_budgets"]["implement"]["limit_usd"] == 0.0

    # 2. 确认 runner 解析该任务引擎配置时立刻生效，且不污染全局默认配置
    task_row = app.state.ctx.db.get_task(tid)
    assert task_row is not None
    eff_an = runner.resolve_stage_engine(task_row, "analyze")
    assert eff_an.max_budget_usd == 5.0
    assert eff_an.max_tool_calls == 120
    assert cfg.engines["analyze"].max_budget_usd == 1.5
    # 总预算=0 表示不限，即使已花 $100 也不应触发总预算熔断
    app.state.ctx.db.add_task_cost(tid, 100.0)
    runner._check_task_budget_fuse(tid, "analyze")
