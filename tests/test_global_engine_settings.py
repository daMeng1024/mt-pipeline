"""全局默认引擎 / 模型 / 思考强度 / 预算覆盖层测试（热生效、持久化、基线恢复、单任务优先级）。"""

from __future__ import annotations

import subprocess
from pathlib import Path

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    DingTalkControlConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    PipelineBehaviorConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.engine_models import EngineModelCatalog


def _make_cfg(tmp_path: Path) -> AppConfig:
    repo = tmp_path / "repo"
    repo.mkdir(exist_ok=True)
    if not (repo / ".git").exists():
        subprocess.run(["git", "-C", str(repo), "init", "-b", "master"], check=True, capture_output=True)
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
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=8.0),
        engines={
            "analyze": StageEngineConfig(engine="claude", model="", max_budget_usd=2.0, max_tool_calls=60, readonly=True),
            "implement": StageEngineConfig(engine="claude", model="", max_budget_usd=3.0, max_tool_calls=100, readonly=False),
            "selftest": StageEngineConfig(engine="claude", model="", max_budget_usd=2.0, max_tool_calls=80, readonly=False),
            "review": StageEngineConfig(engine="agy", model="gemini-4-neon-high", max_budget_usd=1.0, max_tool_calls=50, readonly=True),
            "draft_mr": StageEngineConfig(engine="claude", model="", max_budget_usd=0.8, max_tool_calls=30, readonly=True),
        },
        repo_pool=[RepoPoolEntry(name="slot1", project="trade_cloud", path=str(repo), base_branch="master")],
    )


def _fake_catalog() -> EngineModelCatalog:
    def runner(cmd, timeout):
        if cmd[0] == "codex":
            return (
                '{"models":[{"slug":"gpt-5.6-sol","display_name":"gpt-5.6-sol",'
                '"default_reasoning_level":"high","supported_reasoning_levels":[{"effort":"low"},{"effort":"high"}]}]}'
            )
        return (
            "gemini-4-neon-high\tGemini Neon (High)\n"
            "gemini-4-carbon-high\tGemini Carbon (High)\n"
        )

    return EngineModelCatalog(ttl_sec=600, runner=runner)


def test_global_engine_defaults_hot_apply_persist_and_reset(tmp_path: Path) -> None:
    cfg1 = _make_cfg(tmp_path)
    app1 = create_app(cfg1)
    app1.state.ctx.model_catalog = _fake_catalog()
    app1.state.ctx.engine_defaults.model_catalog = app1.state.ctx.model_catalog
    client1 = TestClient(app1)

    # 1. 初始快照等于 config.yaml 基线
    snap0 = client1.get("/api/settings/engines").json()
    assert snap0["has_override"] is False
    assert snap0["limit_usd"] == 8.0
    assert snap0["stages"]["review"]["engine"] == "agy"
    assert snap0["stages"]["review"]["model"] == "gemini-4-neon-high"
    assert snap0["stages"]["clarify"]["engine"] == "claude"

    # 2. 创建 2 张任务：任务 A 单独定制 review=codex，任务 B 不定制
    t_a = client1.post(
        "/api/tasks",
        json={"zentao_ref": "task-91001", "project": "trade_cloud", "skip_zentao_fetch": True, "manual_title": "A", "manual_desc": "x", "auto_start": False},
    ).json()["task"]["id"]
    t_b = client1.post(
        "/api/tasks",
        json={"zentao_ref": "task-91002", "project": "trade_cloud", "skip_zentao_fetch": True, "manual_title": "B", "manual_desc": "x", "auto_start": False},
    ).json()["task"]["id"]
    assert client1.post(
        f"/api/tasks/{t_a}/budget",
        json={"stage_engines": {"review": {"engine": "codex", "model": "gpt-5.6-sol", "effort": "high"}}},
    ).status_code == 200

    # 3. 拦截未识别/下线模型（400）
    bad = client1.put(
        "/api/settings/engines",
        json={"stages": {"review": {"engine": "agy", "model": "NoSuchModel99", "effort": ""}}},
    )
    assert bad.status_code == 400 and "NoSuchModel99" in bad.text

    # 4. 保存全局修改（传入旧显示名 "Gemini 4 Carbon (High)" 自动归一为稳定 ID "gemini-4-carbon-high"）
    put_res = client1.put(
        "/api/settings/engines",
        json={
            "max_task_cost_usd": 12.0,
            "stages": {
                "review": {"engine": "agy", "model": "Gemini 4 Carbon (High)", "effort": "", "max_budget_usd": 2.5, "max_tool_calls": 60},
                "implement": {"engine": "codex", "model": "gpt-5.6-sol", "effort": "high", "max_budget_usd": 4.0, "max_tool_calls": 120},
            },
        },
    )
    assert put_res.status_code == 200, put_res.text
    body = put_res.json()
    assert body["has_override"] is True
    assert body["limit_usd"] == 12.0
    assert body["stages"]["review"]["model"] == "gemini-4-carbon-high"
    assert body["stages"]["review"]["overridden"] is True
    assert any("gemini-4-carbon-high" in n for n in body["normalized_models"])

    # 5. 热生效校验：任务 B 立即继承新全局默认，任务 A 保留自己的 review 覆盖
    sb_a = client1.get(f"/api/tasks/{t_a}").json()["budget"]["stage_budgets"]
    sb_b = client1.get(f"/api/tasks/{t_b}").json()["budget"]["stage_budgets"]
    assert sb_a["review"]["engine"] == "codex" and sb_a["review"]["model"] == "gpt-5.6-sol"
    assert sb_b["review"]["engine"] == "agy" and sb_b["review"]["model"] == "gemini-4-carbon-high"
    assert sb_b["implement"]["engine"] == "codex" and sb_b["implement"]["effort"] == "high"
    assert client1.get(f"/api/tasks/{t_b}").json()["budget"]["limit_usd"] == 12.0

    # 6. 模拟服务重启（全新 AppConfig + 新 create_app 指向同一 SQLite）：覆盖完整保留
    cfg2 = _make_cfg(tmp_path)
    app2 = create_app(cfg2)
    client2 = TestClient(app2)
    snap2 = client2.get("/api/settings/engines").json()
    assert snap2["has_override"] is True
    assert snap2["limit_usd"] == 12.0
    assert snap2["stages"]["review"]["model"] == "gemini-4-carbon-high"
    assert snap2["stages"]["implement"]["engine"] == "codex"

    # 7. 一键恢复 config.yaml 基线
    rst = client2.delete("/api/settings/engines")
    assert rst.status_code == 200
    snap3 = rst.json()
    assert snap3["has_override"] is False
    assert snap3["limit_usd"] == 8.0
    assert snap3["stages"]["review"]["model"] == "gemini-4-neon-high"
    assert snap3["stages"]["implement"]["engine"] == "claude"
    assert app2.state.ctx.db.get_setting("engine_defaults") is None
